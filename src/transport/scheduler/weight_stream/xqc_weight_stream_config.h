/** Compile-time configuration for weighted stream scheduling. */
#pragma once

/* Include earlier slow-path STREAM data in the DS ERB objective. */
#define XQC_QOE_DS_USE_SEND_HISTORY 0

/* Assign split-stream offsets to path slots in predicted arrival order. */
#define XQC_QOE_DS_REORDER_SEND 1

/* Prefer sampled successful-send rate; 0 keeps the congestion-control estimate.
 * Missing/zero samples always fall back to the congestion-control estimate. */
#define XQC_QOE_DS_USE_SEND_RATE_SAMPLE 0

/* Minimum relative ERB improvement required to change an assignment. */
#define XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO 0.1

/* Allocation/path diagnostics and optional per-packet scheduling logs. */
#define XQC_QOE_SCHED_DEBUG_LOG 0

#define XQC_QOE_SCHED_PACKET_LOG 0

#define XQC_QOE_SCHED_PACKET_LOG_EVERY 1

/* Numerical comparisons and the initial solver cost. */
#define XQC_QOE_EPS (1e-6)
#define XQC_QOE_ERB_TIE_EPS 1e-9
#define XQC_QOE_MAX (1e18)
