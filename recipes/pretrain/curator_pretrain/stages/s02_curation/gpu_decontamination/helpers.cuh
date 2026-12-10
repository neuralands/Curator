// SPDX-License-Identifier: Apache-2.0
// BLAKE2b follows RFC 7693; Bloom LCG follows Marin e19b2990 bloom.rs (MIT).
// Copyright (c) 2023-2025 Kenan Hanke; 2023-2025 Zachary Dremann;
// 2023 Rory McNamara; 2024 Dan Lenski. MIT license reproduced in NOTICE.md.
#include <stdint.h>
#ifndef __CUDACC__
#define __device__
#define __forceinline__ inline
#endif
typedef unsigned long long U64;
typedef long long I64;
__device__ __forceinline__ U64 high_product(U64 a, U64 b) {
#ifdef __CUDA_ARCH__
    return __umul64hi(a,b);
#else
    return (U64)(((unsigned __int128)a*b)>>64);
#endif
}
__device__ __forceinline__ U64 probe_next(U64 &lo, U64 &hi) {
    const U64 al=0x4385df649fcb5cedULL, ah=0x2360ed051fc65da4ULL;
    U64 old=lo, product=old*al;
    hi=high_product(old,al)+old*ah+hi*al+(product==~0ULL);
    lo=product+1;
    return (lo>>32)|(hi<<32);
}
__device__ __forceinline__ U64 rotate(U64 x, int n) { return (x>>n)|(x<<(64-n)); }
__device__ __forceinline__ void mix(U64 &a,U64 &b,U64 &c,U64 &d,U64 x,U64 y) {
    a=a+b+x; d=rotate(d^a,32); c+=d; b=rotate(b^c,24);
    a=a+b+y; d=rotate(d^a,16); c+=d; b=rotate(b^c,63);
}
struct Blake8 {
    U64 h[8], m[16], bytes;
    int used;
    __device__ Blake8():bytes(0),used(0) {
        const U64 iv[8]={0x6a09e667f3bcc908ULL,0xbb67ae8584caa73bULL,0x3c6ef372fe94f82bULL,
            0xa54ff53a5f1d36f1ULL,0x510e527fade682d1ULL,0x9b05688c2b3e6c1fULL,
            0x1f83d9abfb41bd6bULL,0x5be0cd19137e2179ULL};
        for(int i=0;i<8;i++) h[i]=iv[i];
        h[0]^=0x01010008ULL;
        for(int i=0;i<16;i++) m[i]=0;
    }
    __device__ void compress(bool final) {
        const U64 iv[8]={0x6a09e667f3bcc908ULL,0xbb67ae8584caa73bULL,0x3c6ef372fe94f82bULL,
            0xa54ff53a5f1d36f1ULL,0x510e527fade682d1ULL,0x9b05688c2b3e6c1fULL,
            0x1f83d9abfb41bd6bULL,0x5be0cd19137e2179ULL};
        const unsigned char sigma[12][16]={
            {0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15},
            {14,10,4,8,9,15,13,6,1,12,0,2,11,7,5,3},
            {11,8,12,0,5,2,15,13,10,14,3,6,7,1,9,4},
            {7,9,3,1,13,12,11,14,2,6,5,10,4,0,15,8},
            {9,0,5,7,2,4,10,15,14,1,11,12,6,8,3,13},
            {2,12,6,10,0,11,8,3,4,13,7,5,15,14,1,9},
            {12,5,1,15,14,13,4,10,0,7,6,3,9,2,8,11},
            {13,11,7,14,12,1,3,9,5,0,15,4,8,6,2,10},
            {6,15,14,9,11,3,0,8,12,2,13,7,1,4,10,5},
            {10,2,8,4,7,6,1,5,15,11,9,14,3,12,13,0},
            {0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15},
            {14,10,4,8,9,15,13,6,1,12,0,2,11,7,5,3}};
        U64 v[16]; for(int i=0;i<8;i++){v[i]=h[i];v[i+8]=iv[i];}
        v[12]^=bytes; if(final)v[14]=~v[14];
        for(int r=0;r<12;r++){
            const unsigned char *s=sigma[r];
            mix(v[0],v[4],v[8],v[12],m[s[0]],m[s[1]]);
            mix(v[1],v[5],v[9],v[13],m[s[2]],m[s[3]]);
            mix(v[2],v[6],v[10],v[14],m[s[4]],m[s[5]]);
            mix(v[3],v[7],v[11],v[15],m[s[6]],m[s[7]]);
            mix(v[0],v[5],v[10],v[15],m[s[8]],m[s[9]]);
            mix(v[1],v[6],v[11],v[12],m[s[10]],m[s[11]]);
            mix(v[2],v[7],v[8],v[13],m[s[12]],m[s[13]]);
            mix(v[3],v[4],v[9],v[14],m[s[14]],m[s[15]]);
        }
        for(int i=0;i<8;i++)h[i]^=v[i]^v[i+8];
    }
    __device__ void add(unsigned char b) {
        if(used==128){compress(false);used=0;for(int i=0;i<16;i++)m[i]=0;}
        m[used/8]|=((U64)b)<<(8*(used%8)); used++; bytes++;
    }
    __device__ U64 finish(){
        compress(true); U64 x=h[0], result=0;
        for(int i=0;i<8;i++){result=(result<<8)|(x&255);x>>=8;} return result;
    }
};
__device__ __forceinline__ unsigned int decode(const unsigned char *s,I64 &at) {
    unsigned int c=s[at++]; if(c<128)return c;
    int k=(c<224?1:c<240?2:3); c&=(1U<<(6-k))-1;
    for(int j=0;j<k;j++)c=(c<<6)|(s[at++]&63); return c;
}
__device__ __forceinline__ bool in_ranges(unsigned int c,const unsigned int *ranges,I64 n) {
    I64 l=0,r=n;
    while(l<r){I64 mid=(l+r)/2;if(ranges[2*mid+1]<c)l=mid+1;else r=mid;}
    return l<n && ranges[2*l]<=c;
}
