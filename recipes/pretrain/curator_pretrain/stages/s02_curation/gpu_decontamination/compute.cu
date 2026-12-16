// SPDX-License-Identifier: Apache-2.0
extern "C" __global__ void bloom_batch(const U64 *hashes,I64 size,unsigned int *words,U64 bits,U64 k,int insert,unsigned char *out){
    I64 i=(I64)blockIdx.x*blockDim.x+threadIdx.x; if(i>=size)return;
    U64 lo=hashes[i],hi=0; bool hit=true;
    for(U64 j=0;j<k;j++){U64 at=probe_next(lo,hi)%bits;unsigned int mask=1U<<(at%32);
        if(insert)atomicOr(words+at/32,mask);else if(!(words[at/32]&mask)){hit=false;break;}}
    out[i]=hit;
}
// bit 0 = word byte, bit 1 = alphabetic code point, bits 2/3 = document edges.
extern "C" __global__ void classify_bytes(const unsigned char *s, I64 size,
    const unsigned int *alpha, I64 na, const unsigned int *space, I64 ns, unsigned char *flags) {
    I64 i = (I64)blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= size || (s[i] & 0xc0) == 0x80) return;
    I64 next = i;
    unsigned int c = decode(s, next);
    bool blank = c < 128 ? (c == 32 || (c >= 9 && c <= 13) || (c >= 28 && c <= 31)) : in_ranges(c, space, ns);
    bool letter = c < 128 ? ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) : in_ranges(c, alpha, na);
    for (I64 j = i; j < next; ++j) flags[j] = !blank | ((j == i && letter) << 1);
}
extern "C" __global__ void document_edges(const I64 *offsets, I64 docs, unsigned char *flags) {
    I64 d = (I64)blockIdx.x * blockDim.x + threadIdx.x;
    if (d < docs && offsets[d] < offsets[d+1]) {
        flags[offsets[d]] |= 4;
        flags[offsets[d+1]-1] |= 8;
    }
}
__device__ __forceinline__ unsigned char boundary_code(const unsigned char *s,
    const unsigned char *flags, I64 i) {
    bool first = flags[i] & 4, last = flags[i] & 8;
    bool word = flags[i] & 1;
    bool start = word && (first || !(flags[i-1] & 1));
    bool end = word && (last || !(flags[i+1] & 1));
    bool paragraph = first && (last || s[i] != 10 || s[i+1] != 10);
    if (!first && s[i] != 10 && s[i-1] == 10 && !(flags[i-1] & 4) && s[i-2] == 10) paragraph = true;
    // A trailing odd LF after a delimiter is a nonempty, zero-word paragraph.
    if (last && !first && s[i] == 10 && s[i-1] == 10) {
        I64 j = i;
        while (!(flags[j] & 4) && s[j-1] == 10) --j;
        paragraph = (i - j + 1) % 2 != 0;
    }
    return start | (end << 1) | (paragraph << 2);
}
extern "C" __global__ void boundaries(const unsigned char *s, const unsigned char *flags,
    I64 size, unsigned char *out) {
    I64 i = (I64)blockIdx.x * blockDim.x + threadIdx.x;
    if (i < size) out[i] = boundary_code(s, flags, i);
}
// Window edges are NOT document edges. Read neighbours and trailing LF runs from
// the original flag array, including when a window begins inside a UTF-8 sequence.
extern "C" __global__ void boundary_window(const unsigned char *s, const unsigned char *flags,
    I64 base, I64 count, unsigned char *out) {
    I64 i = (I64)blockIdx.x * blockDim.x + threadIdx.x;
    if (i < count) out[i] = boundary_code(s, flags, base + i);
}
// One warp per complete token. Avoid an integer prefix array per input byte.
extern "C" __global__ void token_has_letter(const unsigned char *flags,
    const I64 *starts, const I64 *ends, I64 count, unsigned char *out) {
    I64 token = ((I64)blockIdx.x * blockDim.x + threadIdx.x) >> 5;
    if (token >= count) return;
    unsigned int lane = threadIdx.x & 31;
    bool hit = false;
    for (I64 i = starts[token] + lane; i < ends[token]; i += 32) {
        if (flags[i] & 2) { hit = true; break; }
    }
    bool any = __any_sync(0xffffffffu, hit);
    if (lane == 0) out[token] = any;
}
extern "C" __global__ void paragraph_plan(I64 paras,int n,const I64 *first,const I64 *end,
    const I64 *doc,const unsigned char *alpha,I64 *counts,U64 *docngrams){
    I64 p=(I64)blockIdx.x*blockDim.x+threadIdx.x;if(p>=paras)return;
    I64 c=end[p]-first[p];counts[p]=(c>=n?c-n+1:c>=3?1:0);
    if(c>=n){I64 letters=0;for(I64 j=first[p];j<first[p]+n;j++)letters+=alpha[j];
        U64 good=letters>0;for(I64 j=first[p]+n;j<end[p];j++){
            letters+=alpha[j];letters-=alpha[j-n];good+=letters>0;}
        atomicAdd(docngrams+doc[p],good);}
}
extern "C" __global__ void record_plan(I64 docs,I64 paras,int n,const I64 *tc,const U64 *ng,I64 *counts){
    I64 d=(I64)blockIdx.x*blockDim.x+threadIdx.x;if(d>=docs)return;
    I64 c=tc[d];counts[paras+d]=(ng[d]?0:c>=n?c-n+1:c>=3?1:0);
}
extern "C" __global__ void features(const unsigned char *bytes,const I64 *starts,const I64 *ends,
    const unsigned char *alpha,const I64 *to,const I64 *tc,const I64 *pf,const I64 *pe,const I64 *pd,
    const I64 *offsets,I64 groups,I64 paras,const U64 *ng,int n,I64 base,I64 size,int index_mode,
    U64 *hashes,I64 *records,I64 *groupids,unsigned char *fallback,unsigned char *ngram,unsigned char *valid){
    I64 j=(I64)blockIdx.x*blockDim.x+threadIdx.x;if(j>=size)return;I64 item=base+j,l=0,r=groups;
    while(l<r){I64 mid=(l+r)/2;if(offsets[mid+1]<=item)l=mid+1;else r=mid;}
    I64 g=l;bool fb=g>=paras;I64 d=(fb?g-paras:pd[g]);
    I64 begin=(fb?to[d]:pf[g]),end=(fb?to[d+1]:pe[g]),count=end-begin;
    bool shortfeat=count<n;I64 at=begin+(shortfeat?0:item-offsets[g]);I64 length=(shortfeat?count:n);
    bool letter=false;for(I64 k=0;k<length;k++)letter|=alpha[at+k];
    bool shortdoc=tc[d]>=3 && tc[d]<n;
    bool allowed=!index_mode || (shortdoc?fb:ng[d]>0?(!fb && !shortfeat):fb);
    valid[j]=letter && allowed;records[j]=d;groupids[j]=g;fallback[j]=fb;ngram[j]=!shortfeat;
    if(!valid[j]){hashes[j]=0;return;}
    Blake8 h;for(I64 k=0;k<length;k++){if(k)h.add(32);
        for(I64 x=starts[at+k];x<ends[at+k];x++)h.add(bytes[x]);}
    hashes[j]=h.finish();
}
