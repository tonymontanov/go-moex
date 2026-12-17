#pragma once
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct { double volatility,delivery,client,firm,settlement; } im_result;
int32_t im_position(intptr_t h,const char *account,const char *instrument,int64_t qty,double price,int64_t clearing,im_result *out);
int32_t im_order(intptr_t h,const char *account,const char *instrument,int32_t buy,double price,int64_t qty,im_result *out);
#ifdef __cplusplus
}
#endif
#ifdef __cplusplus
extern "C" {
#endif
typedef struct {
 int32_t rule,calendar,inter;
 double short_ratio;
} im_margin;
typedef struct {
 im_margin settlement,firm,client;
 int32_t firm_delivery,broker_type,client_delivery,no_discount,risk_level;
 double firm_weight,default_weight,client_weight,go_ratio;
 int8_t default_nov,client_nov;
} im_profile;
int32_t im_init(const char*,const char*,const char*);
int32_t im_deinit(void);
int32_t im_create(intptr_t*);
int32_t im_destroy(intptr_t);
int32_t im_load(intptr_t);
int32_t im_register(intptr_t,const char*,const char*,const char*,const im_profile*);
#ifdef __cplusplus
}
#endif
