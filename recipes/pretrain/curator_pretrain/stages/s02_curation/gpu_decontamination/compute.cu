// SPDX-License-Identifier: Apache-2.0
extern "C" __global__ void bloom_batch(const U64 *hashes,I64 size,unsigned int *words,U64 bits,U64 k,int insert,unsigned char *out){
    I64 i=(I64)blockIdx.x*blockDim.x+threadIdx.x; if(i>=size)return;
    U64 lo=hashes[i],hi=0; bool hit=true;
    for(U64 j=0;j<k;j++){U64 at=probe_next(lo,hi)%bits;unsigned int mask=1U<<(at%32);
        if(insert)atomicOr(words+at/32,mask);else if(!(words[at/32]&mask)){hit=false;break;}}
    out[i]=hit;
}
extern "C" __global__ void tokenize(const unsigned char *s,const I64 *offsets,I64 docs,
    const unsigned int *alpha,I64 na,const unsigned int *space,I64 ns,int fill,
    I64 *tc,I64 *pc,const I64 *to,const I64 *po,I64 *starts,I64 *ends,unsigned char *hasalpha,
    I64 *pstart,I64 *pend,I64 *pdoc){
    I64 d=(I64)blockIdx.x*blockDim.x+threadIdx.x;if(d>=docs)return;
    I64 begin=offsets[d],limit=offsets[d+1],nt=0,np=0;
    while(begin<limit){
        I64 end=begin;while(end<limit && !(s[end]==10 && end+1<limit && s[end+1]==10))end++;
        if(end>begin){
            I64 first=nt,at=begin;
            while(at<end){I64 before=at;unsigned int c=decode(s,at);
                if(in_ranges(c,space,ns))continue;
                I64 a=before,b=at;bool letter=in_ranges(c,alpha,na);
                while(at<end){I64 prev=at;unsigned int next=decode(s,at);
                    if(in_ranges(next,space,ns)){at=prev;break;}
                    letter|=in_ranges(next,alpha,na);b=at;}
                if(fill){starts[to[d]+nt]=a;ends[to[d]+nt]=b;hasalpha[to[d]+nt]=letter;}nt++;
            }
            if(fill){pstart[po[d]+np]=to[d]+first;pend[po[d]+np]=to[d]+nt;pdoc[po[d]+np]=d;}np++;
        }
        begin=(end<limit?end+2:limit);
    }
    if(!fill){tc[d]=nt;pc[d]=np;}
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
