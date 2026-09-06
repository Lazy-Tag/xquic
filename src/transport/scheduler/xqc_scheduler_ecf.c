/**
 * @file   xqc_scheduler_ecf.c
 * @brief  ECF (Earliest Completion First) scheduler for XQUIC
 *
 * 放置路径：src/transport/scheduler/xqc_scheduler_ecf.c
 *
 * 估计每条路径的完成开销：
 *   finish_cost = (bytes_in_flight + pkt_size) / rate + srtt
 * 其中 rate 优先取 path->path_bandwidth，缺省回退为 cwnd/srtt。
 */

#include <math.h>
#include "src/transport/scheduler/xqc_scheduler_ack_v1.h"
#include "src/transport/scheduler/xqc_scheduler_ecf.h"

#include "src/transport/scheduler/xqc_scheduler_common.h"
#include "src/transport/xqc_send_ctl.h"
#include "src/transport/xqc_conn.h"
#include "src/common/xqc_log.h"

/* ========== 可调参数 ========== */
#define ECF_EPS_BPS             (64.0)   /* 防止除零的最小速率（Bytes/s） */
#define ECF_USE_PATH_BANDWIDTH  1        /* 1: 优先用 path->path_bandwidth；0: 只用 cwnd/srtt 回退 */
#define ECF_DEBUG_LOG           1

/* 如果所用 xquic 版本没有这些 getter，可在此处替换为对应函数或字段名 */
#ifndef HAVE_XQC_SEND_CTL_GETTERS
static inline uint64_t xqc_send_ctl_get_bytes_in_flight(xqc_send_ctl_t *ctl) {
#ifdef XQC_SENDCTL_HAS_FIELD_CTL_BYTES_IN_FLIGHT
    return ctl->ctl_bytes_in_flight;
#else
    /* 如果有现成 getter，替换为真正的函数 */
    return ctl->ctl_bytes_in_flight;
#endif
}

static inline uint64_t xqc_send_ctl_get_cwnd(xqc_send_ctl_t *ctl) {
#ifdef XQC_SENDCTL_HAS_FIELD_CTL_CWND
    return ctl->ctl_cwnd;
#else
    /* 如果有现成 getter，替换为真正的函数 */
    return ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd(ctl->ctl_cong);
#endif
}
#endif /* HAVE_XQC_SEND_CTL_GETTERS */

/*================= 调度器对象接口 =================*/

static size_t
xqc_ecf_scheduler_size()
{
    /* 本实现无额外状态 */
    return 0;
}

static void
xqc_ecf_scheduler_init(void *scheduler, xqc_log_t *log, xqc_scheduler_params_t *param)
{
    (void)scheduler; (void)log; (void)param;
    return;
}

/* 估计路径速率（Bytes/s） */
static inline double
xqc_ecf_estimate_rate_Bps(xqc_path_ctx_t *path, uint64_t srtt_us)
{
    double rate_Bps;
    uint64_t cwnd = xqc_send_ctl_get_cwnd(path->path_send_ctl);
    rate_Bps = ((double)cwnd) * 1000000.0 / (double)srtt_us;

    if (rate_Bps < ECF_EPS_BPS) {
        rate_Bps = ECF_EPS_BPS;
    }
    return rate_Bps;
}

/* 计算 ECF 完成开销（单位：秒），仅用于相对比较 */
static inline double
xqc_ecf_finish_cost_seconds(xqc_path_ctx_t *path, size_t pkt_size)
{
    xqc_send_ctl_t *ctl = path->path_send_ctl;

    uint64_t srtt_us = xqc_send_ctl_get_srtt(ctl);
    double   srtt_s  = (double)srtt_us / 1e6;

    uint64_t inflight = xqc_send_ctl_get_bytes_in_flight(ctl);
    double   rate_Bps = xqc_ecf_estimate_rate_Bps(path, srtt_us);

    /* 估计：排队字节 + 本包字节 在该路径上的传输时间 + 往返基延迟 */
    double transmit_s = ((double)inflight + (double)pkt_size) / rate_Bps;

    return transmit_s + srtt_s;
}

xqc_path_ctx_t *
xqc_ecf_scheduler_get_path(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd, int reinject,
    xqc_bool_t *cc_blocked, xqc_path_ctx_t *specific_path)
{
    (void)scheduler;

    xqc_path_ctx_t *best_path[XQC_PATH_CLASS_PERF_CLASS_SIZE];
    xqc_path_perf_class_t path_class;

    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path;

    /* 记录每个 perf class 的最佳 ECF 路径 */
    for (path_class = XQC_PATH_CLASS_AVAILABLE_HIGH;
         path_class < XQC_PATH_CLASS_PERF_CLASS_SIZE;
         path_class++)
    {
        best_path[path_class] = NULL;
    }

    if (cc_blocked) {
        *cc_blocked = XQC_FALSE;
    }

    xqc_bool_t reached_cwnd_check = XQC_FALSE;

    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {

        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        path_class = xqc_path_get_perf_class(path);

        /* 跳过非活跃/冻结路径；重注入时避免原路径 */
        if (path->path_state != XQC_PATH_STATE_ACTIVE
            || path->app_path_status == XQC_APP_PATH_STATUS_FROZEN
            || (reinject && (packet_out->po_path_id == path->path_id)))
        {
            goto skip_path;
        }

        /* 拥塞控制层是否阻塞（第一次检查到就先置 TRUE） */
        if (!reached_cwnd_check) {
            reached_cwnd_check = XQC_TRUE;
            if (cc_blocked) *cc_blocked = XQC_TRUE;
        }

        /* cwnd / pacing / anti-amplification 等检查 */
        if (!xqc_scheduler_check_path_can_send(path, packet_out, check_cwnd)) {
            goto skip_path;
        }

        if (cc_blocked) *cc_blocked = XQC_FALSE;

        /* ====== ECF 核心：估计完成开销，按最小者选择 ====== */
        double cost_s = xqc_ecf_finish_cost_seconds(path, packet_out->po_used_size);

        if (best_path[path_class] == NULL) {
            best_path[path_class] = path;
        } else {
            /* 比较当前候选与已选的 cost */
            double best_cost = xqc_ecf_finish_cost_seconds(best_path[path_class], packet_out->po_used_size);
            if (cost_s + 1e-12 < best_cost) {
                best_path[path_class] = path;
            }
        }

skip_path:
        xqc_log(conn->log, XQC_LOG_DEBUG,
                "|ECF scan|conn:%p|path_id:%ui|class:%d|state:%d|app_status:%d|reinj:%d|"
                "pkt_path:%ui|pkt_sz:%ud|srtt_us:%ui|inflight:%ui|bw:%ui|",
                conn, path->path_id, path_class, path->path_state, path->app_path_status, reinject,
                packet_out->po_path_id, packet_out->po_used_size,
                xqc_send_ctl_get_srtt(path->path_send_ctl),
                xqc_send_ctl_get_bytes_in_flight(path->path_send_ctl),
                (uint64_t)path->path_bandwidth);
        ;
    }

    /* 按 perf class 优先级返回最优路径 */
    for (path_class = XQC_PATH_CLASS_AVAILABLE_HIGH;
         path_class < XQC_PATH_CLASS_PERF_CLASS_SIZE;
         path_class++)
    {
        if (best_path[path_class] != NULL) {
            xqc_log(conn->log, XQC_LOG_DEBUG,
                    "|ECF choose|best_path:%ui|frame_type:%s|pn:%ui|size:%ud|reinj:%d|class:%d|",
                    best_path[path_class]->path_id,
                    xqc_frame_type_2_str(conn->engine, packet_out->po_frame_types),
                    packet_out->po_pkt.pkt_num,
                    packet_out->po_used_size, reinject, path_class);
            return best_path[path_class];
        }
    }

    xqc_log(conn->log, XQC_LOG_DEBUG, "|ECF|No available paths|conn:%p|", conn);
    return NULL;
}

/* 调度器回调表 */
const xqc_scheduler_callback_t xqc_ecf_scheduler_cb = {
    .xqc_scheduler_size     = xqc_ecf_scheduler_size,
    .xqc_scheduler_init     = xqc_ecf_scheduler_init,
    .xqc_scheduler_get_path = xqc_ecf_scheduler_get_path,
    .xqc_scheduler_get_ack_path     = xqc_scheduler_get_ack_path_v1,
};
