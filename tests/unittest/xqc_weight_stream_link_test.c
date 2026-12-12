/* Link the normal library objects: never include production .c files here.
 * Only stream lookup and packet emission are intercepted at the linker. */
#include "src/transport/scheduler/weight_stream/xqc_weight_stream_internal.h"
#include <stdio.h>
#include <stdlib.h>

/* These checks remain enabled in release builds. */
#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #expr); exit(1); \
} } while (0)
#define CLOSE(a, b) CHECK(fabs((a) - (b)) < 1e-6)

static xqc_connection_t conn;
static xqc_stream_t streams[4];
static xqc_packet_out_t packets[4];
static xqc_path_ctx_t paths[2];
static xqc_send_ctl_t ctls[2];
static xqc_send_queue_t send_queue;
static uint64_t cwnds[2];
static unsigned stream_count;
static unsigned rejected;
static unsigned attempts;
static uint64_t sent_bytes[4];
static uint32_t arrival_bw[2];
static unsigned path_rejected[2];
static struct { unsigned stream, path; uint64_t offset; double tx, arrival; }
    arrival_records[128];
static unsigned arrival_count;

xqc_stream_t *
__wrap_xqc_find_stream_by_id(xqc_stream_id_t id, xqc_id_hash_table_t *unused)
{
    for (unsigned i = 0; i < stream_count; ++i) {
        if (streams[i].stream_id == id) return &streams[i];
    }
    return NULL;
}

int
__wrap_xqc_conn_schedule_packets_limited(xqc_connection_t *c, xqc_list_head_t *head,
    xqc_bool_t cc, xqc_send_type_t type, xqc_path_ctx_t *path,
    uint32_t limit, uint32_t *bytes)
{
    if (bytes) *bytes = 0;
    for (unsigned i = 0; i < stream_count; ++i) {
        if (head != &streams[i].stream_send_queue) continue;
        attempts++;
        if ((rejected & (1U << i)) || xqc_list_empty(head)
            || (path && (path_rejected[path->path_id] & (1U << i)))) return 0;
        xqc_packet_out_t *pkt = xqc_list_entry(head->next, xqc_packet_out_t, po_list);
        if (path && xqc_conn_qoe_path_send_budget(path) < pkt->po_used_size) return 0;
        if (bytes) *bytes = pkt->po_used_size;
        sent_bytes[i] += pkt->po_used_size;
        if (path) path->path_schedule_bytes += pkt->po_used_size;
        if (path && arrival_bw[path->path_id]) {
            CHECK(arrival_count < 128);
            unsigned r = arrival_count++;
            arrival_records[r].stream = i;
            arrival_records[r].path = path->path_id;
            arrival_records[r].offset = pkt->po_stream_offset;
            arrival_records[r].tx = (double)path->path_schedule_bytes * 1e6
                / arrival_bw[path->path_id];
            arrival_records[r].arrival = arrival_records[r].tx
                + xqc_conn_qoe_data_owd_us(path);
        }
        xqc_list_del_init(&pkt->po_list);
        return 1;
    }
    return 0;
}

static uint64_t get_cwnd(void *p) { return *(uint64_t *)p; }
static xqc_usec_t test_clock(void) { return 1000000; }
static xqc_cong_ctrl_callback_t congestion = { .xqc_cong_ctl_get_cwnd = get_cwnd };

static void enqueue(unsigned i, unsigned bytes)
{
    CHECK(xqc_list_empty(&streams[i].stream_send_queue));
    packets[i].po_used_size = bytes;
    xqc_list_add_tail(&packets[i].po_list, &streams[i].stream_send_queue);
}

static void init(void)
{
    memset(&conn, 0, sizeof(conn));
    memset(streams, 0, sizeof(streams));
    memset(packets, 0, sizeof(packets));
    memset(paths, 0, sizeof(paths));
    memset(ctls, 0, sizeof(ctls));
    memset(&send_queue, 0, sizeof(send_queue));
    memset(sent_bytes, 0, sizeof(sent_bytes));
    memset(arrival_bw, 0, sizeof(arrival_bw));
    memset(path_rejected, 0, sizeof(path_rejected));
    arrival_count = 0;
    congestion.xqc_cong_ctl_get_bandwidth_estimate = NULL;
    stream_count = 2;
    rejected = attempts = 0;
    conn.conn_type = XQC_CONN_TYPE_SERVER;
    conn.conn_send_queue = &send_queue;
    xqc_init_list_head(&send_queue.sndq_send_packets);
    for (unsigned p = 0; p < XQC_PNS_N; ++p) {
        xqc_init_list_head(&send_queue.sndq_unacked_packets[p]);
    }
    conn.conn_settings.max_pkt_out_size = 1200;
    conn.conn_settings.mp_scheduler_t = 1;
    conn.conn_qoe_state.stream_size = 2;
    conn.conn_qoe_state.allocation_version = 1;
    xqc_init_list_head(&conn.conn_all_streams);
    xqc_init_list_head(&conn.conn_paths_list);
    for (unsigned i = 0; i < 4; ++i) {
        streams[i].stream_id = 4 * i;
        streams[i].qoe_video_index = (int)i;
        streams[i].stream_conn = &conn;
        xqc_init_list_head(&streams[i].stream_send_queue);
        xqc_init_list_head(&packets[i].po_list);
        if (i < stream_count) xqc_list_add_tail(&streams[i].all_stream_list, &conn.conn_all_streams);
    }
    for (unsigned i = 0; i < 2; ++i) {
        conn.conn_qoe_state.stream_ids[i] = i;
        conn.conn_qoe_state.ratios[i] = 500;
        paths[i].path_id = i;
        for (unsigned type = 0; type < XQC_SEND_TYPE_N; ++type) {
            xqc_init_list_head(&paths[i].path_schedule_buf[type]);
        }
        paths[i].path_state = XQC_PATH_STATE_ACTIVE;
        paths[i].path_send_ctl = &ctls[i];
        ctls[i].ctl_cong = &cwnds[i];
        ctls[i].ctl_cong_callback = &congestion;
        ctls[i].ctl_srtt = (i + 1) * 10000;
        cwnds[i] = 1000000;
        xqc_list_add_tail(&paths[i].path_list, &conn.conn_paths_list);
        streams[i].stream_path_ratios[0] = 0.5;
        streams[i].stream_path_ratios[1] = 0.5;
    }
    xqc_conn_weighted_stream_schedule(&conn);
}


static void test_wrr(void)
{
    init();
    conn.conn_settings.mp_scheduler_t = 0;
    enqueue(0, 300);
    enqueue(1, 1200);
    xqc_conn_weighted_stream_schedule(&conn);
    CLOSE(sent_bytes[0], 300);
    CLOSE(sent_bytes[1], 1200);
    /* Paths 0/1 are occupied, so WRR retains the unbound credit slot 2. */
    CLOSE(conn.conn_qoe_sched.deficit[2][0], 300);
    CLOSE(conn.conn_qoe_sched.deficit[2][1], 600);
    CLOSE(streams[0].stream_path_ratios[0], 0);
}

static void test_blocked_retry(void)
{
    init();
    conn.conn_settings.mp_scheduler_t = 0;
    enqueue(0, 1200);
    enqueue(1, 1200);
    rejected = 1;
    xqc_conn_weighted_stream_schedule(&conn);
    CLOSE(sent_bytes[0], 0);
    CLOSE(sent_bytes[1], 1200);
    CLOSE(conn.conn_qoe_sched.deficit[2][0], 1800);
    CLOSE(conn.conn_qoe_sched.deficit[2][1], -600);
    rejected = 0;
    xqc_conn_weighted_stream_schedule(&conn);
    CLOSE(sent_bytes[0], 1200);
}

static void test_ds_path_accounting(void)
{
    init();
    enqueue(0, 300);
    enqueue(1, 1200);
    cwnds[0] = 0;
    xqc_conn_weighted_stream_schedule(&conn);
    CLOSE(sent_bytes[0], 300);
    CLOSE(sent_bytes[1], 1200);
    CLOSE(paths[0].path_schedule_bytes, 0);
    CLOSE(paths[1].path_schedule_bytes, 1500);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], 0);
    CLOSE(conn.conn_qoe_sched.deficit[1][0] + conn.conn_qoe_sched.deficit[1][1], 0);
    CLOSE(conn.conn_qoe_sched.deficit[2][0], 0);
}

static void test_chunk_head_transition(void)
{
    init();
    conn.conn_settings.mp_scheduler_t = 0;
    stream_count = 3;
    streams[2].qoe_video_index = 0;
    streams[2].stream_stats.create_time = 1;
    xqc_list_add_tail(&streams[2].all_stream_list, &conn.conn_all_streams);
    enqueue(0, 300);
    enqueue(1, 1200);
    enqueue(2, 300);
    xqc_conn_weighted_stream_schedule(&conn);
    CLOSE(sent_bytes[2], 0);
    CLOSE(streams[2].stream_weight, 0);
    streams[0].stream_sent_fin = 1;
    xqc_conn_weighted_stream_schedule(&conn);
    CLOSE(sent_bytes[2], 300);
    CLOSE(streams[2].stream_weight, .5);
    CHECK(xqc_conn_qoe_sched_find_stream(&conn.conn_qoe_sched, streams[0].stream_id) == -1);
    CHECK(xqc_conn_qoe_sched_find_stream(&conn.conn_qoe_sched, streams[2].stream_id) >= 0);
}

#if XQC_QOE_DS_REORDER_SEND
static uint32_t test_bandwidth(void *p)
{
    return arrival_bw[p == &cwnds[0] ? 0 : 1];
}

static xqc_packet_out_t arrival_packets[2][32];

static void arrival_init(unsigned n0, unsigned n1)
{
    init();
    memset(arrival_packets, 0, sizeof(arrival_packets));
    arrival_bw[0] = arrival_bw[1] = 120000;
    congestion.xqc_cong_ctl_get_bandwidth_estimate = test_bandwidth;
    ctls[0].ctl_srtt = 10000;
    ctls[1].ctl_srtt = 50000;
    for (unsigned i = 0; i < 2; ++i) {
        streams[i].stream_path_ratios[0] = .5;
        streams[i].stream_path_ratios[1] = .5;
        for (unsigned j = 0; j < (i ? n1 : n0); ++j) {
            xqc_packet_out_t *p = &arrival_packets[i][j];
            p->po_used_size = 1200;
            p->po_stream_id = streams[i].stream_id;
            p->po_stream_offset = j * 1200;
            p->po_frame_types = XQC_FRAME_BIT_STREAM;
            xqc_list_add_tail(&p->po_list, &streams[i].stream_send_queue);
        }
    }
}

static void test_arrival_order_and_rates(void)
{
    for (unsigned unequal = 0; unequal < 2; ++unequal) {
        arrival_init(20, 0);
        if (unequal) { arrival_bw[0] = 60000; arrival_bw[1] = 180000; }
        CHECK(xqc_ds_schedule(&conn) == 20);
        CHECK(arrival_count == 20);
        unsigned wire_inversions = 0, path_count[2] = {0, 0};
        for (unsigned i = 0; i < arrival_count; ++i) {
            CHECK(arrival_records[i].offset == i * 1200);
            path_count[arrival_records[i].path]++;
            if (i) CHECK(arrival_records[i].arrival >= arrival_records[i - 1].arrival);
            for (unsigned j = 0; j < i; ++j) {
                if (arrival_records[i].tx < arrival_records[j].tx) wire_inversions++;
            }
        }
        CHECK(wire_inversions > 0 && path_count[0] > 0 && path_count[1] > 0);
        CHECK(xqc_list_empty(&streams[0].stream_send_queue));
    }
}

static void test_arrival_competing_credit_and_failure(void)
{
    /* The historical failure: B consumes all fast slots; A's prefix must not
     * stay queued behind a higher offset committed to the slow path. */
    arrival_init(3, 3);
    cwnds[0] = 2400; cwnds[1] = 1200;
    streams[1].stream_path_ratios[0] = 1;
    streams[1].stream_path_ratios[1] = 0;
    conn.conn_qoe_sched.deficit[0][0] = -5000;
    conn.conn_qoe_sched.deficit[0][1] = 5000;
    CHECK(xqc_ds_schedule(&conn) == 3);
    CHECK(arrival_records[0].stream == 1 && arrival_records[0].path == 0);
    CHECK(arrival_records[1].stream == 1 && arrival_records[1].path == 0);
    CHECK(arrival_records[2].stream == 0 && arrival_records[2].offset == 0);
    CHECK(streams[0].stream_send_queue.next == &arrival_packets[0][1].po_list);

    arrival_init(3, 0);
    path_rejected[0] = 1;
    CHECK(xqc_ds_schedule(&conn) == 3);
    for (unsigned i = 0; i < 3; ++i) {
        CHECK(arrival_records[i].path == 1 && arrival_records[i].offset == i * 1200);
    }
    CLOSE(conn.conn_qoe_sched.deficit[0][0], 0);

    arrival_init(3, 3);
    rejected = 3;
    CHECK(xqc_ds_schedule(&conn) == 0);
    CHECK(arrival_count == 0);
    for (unsigned p = 0; p < 2; ++p) for (unsigned i = 0; i < 2; ++i)
        CLOSE(conn.conn_qoe_sched.deficit[p][i], 0);
}

static void test_arrival_budget_and_fallback(void)
{
    arrival_init(2, 0);
    arrival_bw[0] = 12000;
    arrival_packets[0][1].po_used_size = 100;
    CHECK(xqc_ds_schedule(&conn) == 2);
    CHECK(arrival_records[0].path == 1 && arrival_records[1].path == 1);
    CHECK(arrival_records[1].arrival >= arrival_records[0].arrival);

    arrival_init(2, 0);
    ctls[0].ctl_pacing.pacing_on = 1;
    ctls[0].ctl_pacing.ctl_ctx = &ctls[0];
    ctls[0].path_timer_manager.timer[XQC_TIMER_PACING].timer_is_set = 1;
    ctls[0].path_timer_manager.timer[XQC_TIMER_PACING].expire_time = test_clock() + 100000;
    CHECK(xqc_ds_schedule(&conn) == 2);
    CHECK(arrival_records[0].path == 1);

    arrival_init(10, 0);
    conn.conn_settings.so_sndbuf = 2400;
    CHECK(xqc_ds_schedule(&conn) == 4);
    CHECK(paths[0].path_schedule_bytes == 2400 && paths[1].path_schedule_bytes == 2400);

    arrival_init(10, 0);
    paths[0].path_schedule_bytes = 6000; /* existing queued data delays fast slots */
    CHECK(xqc_ds_schedule(&conn) == 10);
    CHECK(arrival_records[0].path == 1);

    arrival_init(3, 0);
    streams[0].stream_path_ratios[0] = 1;
    streams[0].stream_path_ratios[1] = 0;
    CHECK(xqc_ds_arrival_schedule(&conn) == -1);
    streams[0].stream_path_ratios[0] = .5;
    streams[0].stream_path_ratios[1] = .5;
    paths[1].app_path_status = XQC_APP_PATH_STATUS_FROZEN;
    CHECK(xqc_ds_arrival_schedule(&conn) == -1);
    paths[1].app_path_status = XQC_APP_PATH_STATUS_AVAILABLE;
    arrival_packets[0][0].po_flag = XQC_POF_RETRANSED;
    CHECK(xqc_ds_arrival_schedule(&conn) == -1);
    CHECK(arrival_count == 0);

    arrival_init(3, 0);
    arrival_packets[0][1].po_frame_types |= XQC_FRAME_BIT_ACK;
    CHECK(xqc_ds_schedule(&conn) == 3); /* same-call FIFO after a partial batch */
    CHECK(xqc_list_empty(&streams[0].stream_send_queue));
}
#endif

int main(void)
{
    xqc_monotonic_timestamp = test_clock;
    test_wrr();
    test_blocked_retry();
    test_ds_path_accounting();
    test_chunk_head_transition();
#if XQC_QOE_DS_REORDER_SEND
    test_arrival_order_and_rates();
    test_arrival_competing_credit_and_failure();
    test_arrival_budget_and_fallback();
#endif
    puts("Separately linked WRR/DS accounting, lifecycle and arrival-order tests passed");
    return 0;
}
