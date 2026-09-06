/**
* @file   xqc_scheduler_ecf.h
 * @brief  ECF (Earliest Completion First) scheduler for XQUIC
 *
 */

#ifndef XQC_SCHEDULER_ECF_H
#define XQC_SCHEDULER_ECF_H

#include "src/transport/scheduler/xqc_scheduler_common.h"

#ifdef __cplusplus
extern "C" {
#endif

    extern const xqc_scheduler_callback_t xqc_ecf_scheduler_cb;

#ifdef __cplusplus
}
#endif

#endif /* XQC_SCHEDULER_ECF_H */