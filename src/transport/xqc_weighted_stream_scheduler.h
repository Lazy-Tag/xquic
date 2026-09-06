/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#ifndef _XQC_WEIGHTED_STREAM_SCHEDULER_H_INCLUDED_
#define _XQC_WEIGHTED_STREAM_SCHEDULER_H_INCLUDED_

#include "src/transport/xqc_conn.h"

int xqc_conn_schedule_packets_limited(xqc_connection_t *conn,
    xqc_list_head_t *head, xqc_bool_t packets_are_limited_by_cc,
    xqc_send_type_t send_type, xqc_path_ctx_t *specific_path,
    uint32_t packet_limit, uint32_t *scheduled_bytes);

void xqc_conn_weighted_stream_schedule(xqc_connection_t *conn);

#endif /* _XQC_WEIGHTED_STREAM_SCHEDULER_H_INCLUDED_ */
