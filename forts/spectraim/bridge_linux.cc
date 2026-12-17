//go:build amd64 && cgo && spectraim

#include <SpectraIM.h>

static_assert(sizeof(vba_int) == 8);
static_assert(sizeof(intptr_t) == 8);

extern "C" const char *im_version() {
    return GetSpectraIMLibraryVersion();
}

#include "bridge.h"

int32_t im_position(intptr_t h,const char *account,const char *instrument,int64_t qty,double price,int64_t clearing,im_result *out) {
    return SetPosition(h,account,instrument,qty,price,&out->volatility,&out->delivery,&out->client,
                       &out->firm,&out->settlement,Enums::AccountHierarchyRecordType::Client,clearing);
}

int32_t im_order(intptr_t h,const char *account,const char *instrument,int32_t buy,double price,int64_t qty,im_result *out) {
    return ChangeOrder(h,account,instrument,buy,price,qty,&out->volatility,&out->delivery,
                       &out->client,&out->firm,&out->settlement);
}

int32_t im_init(const char *path, const char *user, const char *password) {
    return InitSpectraIM(path,user,password);
}
int32_t im_deinit() { return DeInitSpectraIM(); }
int32_t im_create(intptr_t *handle) { return CreateSpectraIMCalculator(*handle); }
int32_t im_destroy(intptr_t handle) { return DestroySpectraIMCalculator(handle); }
int32_t im_load(intptr_t handle) { return GetInstrumentParameters(handle,nullptr); }

int32_t im_register(intptr_t h,const char *settlement,const char *broker,const char *client,const im_profile *p) {
    using namespace Enums;
    const auto &s=p->settlement;
    auto rc=RegisterSettlementAccount(h,settlement,MarginRule(s.rule),SpreadMarginType(s.calendar),
                                      SpreadMarginType(s.inter),s.short_ratio);
    if(rc) return rc;
    const auto &f=p->firm;
    rc=RegisterFirm(h,broker,p->firm_delivery,p->firm_weight,p->default_weight,
                    BrokerAccountType(p->broker_type),settlement,SpreadMarginType(f.calendar),
                    MarginRule(f.rule),SpreadMarginType(f.inter),f.short_ratio,p->default_nov);
    if(rc) return rc;
    const auto &c=p->client;
    return RegisterPart(h,client,p->no_discount,p->client_delivery,p->client_weight,
                        SpreadMarginType(c.calendar),SpreadMarginType(c.inter),p->go_ratio,
                        c.short_ratio,ClientRiskLevel(p->risk_level),p->client_nov);
}
