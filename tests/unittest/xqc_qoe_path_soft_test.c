/* Exercise the production scheduler with deterministic packet emission. */
#include "src/transport/scheduler/weight_stream/xqc_weight_stream_config.h"

#ifdef XQC_TEST_DS_USE_SEND_RATE_SAMPLE
#undef XQC_QOE_DS_USE_SEND_RATE_SAMPLE
#define XQC_QOE_DS_USE_SEND_RATE_SAMPLE XQC_TEST_DS_USE_SEND_RATE_SAMPLE
#endif

#ifdef XQC_TEST_DS_REORDER_SEND
#undef XQC_QOE_DS_REORDER_SEND
#define XQC_QOE_DS_REORDER_SEND XQC_TEST_DS_REORDER_SEND
#endif

/* Test variants override settings after loading the production defaults. */
#ifdef XQC_TEST_DS_USE_SEND_HISTORY
#undef XQC_QOE_DS_USE_SEND_HISTORY
#define XQC_QOE_DS_USE_SEND_HISTORY XQC_TEST_DS_USE_SEND_HISTORY
#endif
#ifdef XQC_TEST_ERB_IMPROVE_RATIO
#undef XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO
#define XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO XQC_TEST_ERB_IMPROVE_RATIO
#endif
#define xqc_find_stream_by_id test_find_stream
#define xqc_conn_schedule_packets_limited test_schedule_packets
#define xqc_conn_weighted_stream_schedule test_weighted_schedule
#include "src/transport/scheduler/weight_stream/xqc_weight_stream_common.c"
#include "src/transport/scheduler/weight_stream/xqc_wrr.c"
#include "src/transport/scheduler/weight_stream/xqc_ds.c"
#include "src/transport/scheduler/weight_stream/xqc_ds_erb.c"
#include "src/transport/scheduler/weight_stream/xqc_ds_arrival.c"
#include "src/transport/scheduler/weight_stream/xqc_weighted_stream_scheduler.c"
#undef xqc_find_stream_by_id
#undef xqc_conn_schedule_packets_limited
#undef xqc_conn_weighted_stream_schedule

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
static xqc_packet_out_t history_packet;
static uint64_t cwnds[2];
static unsigned stream_count;
static unsigned rejected;
static unsigned attempts;
static uint64_t sent_bytes[4];

xqc_stream_t *
test_find_stream(xqc_stream_id_t id, xqc_id_hash_table_t *unused)
{
    for (unsigned i = 0; i < stream_count; ++i) {
        if (streams[i].stream_id == id) return &streams[i];
    }
    return NULL;
}

int
test_schedule_packets(xqc_connection_t *c, xqc_list_head_t *head,
    xqc_bool_t cc, xqc_send_type_t type, xqc_path_ctx_t *path,
    uint32_t limit, uint32_t *bytes)
{
    if (bytes) *bytes = 0;
    for (unsigned i = 0; i < stream_count; ++i) {
        if (head != &streams[i].stream_send_queue) continue;
        attempts++;
        if ((rejected & (1U << i)) || xqc_list_empty(head)) return 0;
        xqc_packet_out_t *pkt = xqc_list_entry(head->next, xqc_packet_out_t, po_list);
        if (path && xqc_conn_qoe_path_send_budget(path) < pkt->po_used_size) return 0;
        if (bytes) *bytes = pkt->po_used_size;
        sent_bytes[i] += pkt->po_used_size;
        if (path) path->path_schedule_bytes += pkt->po_used_size;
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
    memset(&history_packet, 0, sizeof(history_packet));
    memset(sent_bytes, 0, sizeof(sent_bytes));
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
    CHECK(xqc_conn_apply_qoe_stream_weights(&conn));
    xqc_qoe_sched_sync(&conn);
}

static void test_send_bandwidth_timer(void)
{
    init();
    xqc_log_t quiet_log = {0};
    xqc_path_ctx_t *path = &paths[0];
    xqc_send_ctl_t *ctl = &ctls[0];
    ctl->ctl_conn = &conn;
    ctl->ctl_path = path;
    ctl->ctl_srtt = 100000;
    path->path_bandwidth_sample_time = 1000000;
    xqc_timer_init(&ctl->path_timer_manager, &quiet_log, ctl);
    xqc_timer_t *timer = &ctl->path_timer_manager.timer[XQC_TIMER_BANDWIDTH_CALCULATE];
    double fallback = (double)cwnds[0] * 10;

    /* Startup and legacy wire counters must not invent successful sends. */
    path->path_recv_or_send_for_bw_calc = 999999;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 1100000, ctl);
    CHECK(!path->path_send_bandwidth_valid);
    CLOSE(xqc_conn_qoe_path_bw_bytesps(path), fallback);
    ctl->ctl_bytes_send = 10000;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 1200000, ctl);
    CHECK(path->path_send_bandwidth_valid);
    CHECK(path->path_send_bandwidth == 800000);
    CLOSE(xqc_conn_qoe_path_bw_bytesps(path),
          XQC_QOE_DS_USE_SEND_RATE_SAMPLE ? 100000 : fallback);
    CHECK(!path->path_recv_bandwidth_valid);

    /* Reads and duplicate callbacks cannot consume unsampled bytes. */
    ctl->ctl_bytes_send += 20000;
    for (unsigned i = 0; i < 100; ++i) {
        CLOSE(xqc_conn_qoe_path_bw_bytesps(path),
              XQC_QOE_DS_USE_SEND_RATE_SAMPLE ? 100000 : fallback);
    }
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 1200000, ctl);
    CHECK(path->path_send_sample_bytes == 10000);
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 1300000, ctl);
    CHECK(fabs(path->path_send_bandwidth
        - (800000 * exp(-1.0) + 1600000 * (1 - exp(-1.0)))) < 1);

    /* A delayed callback uses elapsed time; changed RTT sets smoothing/cadence. */
    uint64_t previous = path->path_send_bandwidth;
    ctl->ctl_srtt = 200000;
    ctl->ctl_bytes_send += 150000;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 2800000, ctl);
    CHECK(fabs(path->path_send_bandwidth
        - (previous * exp(-7.5) + 800000 * (1 - exp(-7.5)))) < 1);
    CHECK(timer->expire_time == 3000000);
    previous = path->path_send_bandwidth;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 3000000, ctl);
    CHECK(fabs(path->path_send_bandwidth - previous * exp(-1.0)) < 1);
    for (unsigned i = 1; i <= 30; ++i) {
        timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 3000000 + i * 200000, ctl);
    }
    CHECK(path->path_send_bandwidth == 0);
    CLOSE(xqc_conn_qoe_path_bw_bytesps(path), fallback / 2);

    /* Counter reset and clock rollback invalidate/rebase the window. */
    ctl->ctl_bytes_send = 10;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 9200000, ctl);
    CHECK(!path->path_send_bandwidth_valid);
    CHECK(path->path_send_sample_bytes == 10);
    ctl->ctl_bytes_send += 20000;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 9400000, ctl);
    CLOSE(xqc_conn_qoe_path_bw_bytesps(path),
          XQC_QOE_DS_USE_SEND_RATE_SAMPLE ? 100000 : fallback / 2);
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 1000000, ctl);
    CHECK(!path->path_send_bandwidth_valid);
    CHECK(path->path_send_sample_bytes == ctl->ctl_bytes_send);
    ctl->ctl_srtt = 0;
    conn.conn_settings.initial_rtt = 100000;
    ctl->ctl_bytes_send += 10000;
    timer->timeout_cb(XQC_TIMER_BANDWIDTH_CALCULATE, 1100000, ctl);
    CLOSE(xqc_conn_qoe_path_bw_bytesps(path),
          XQC_QOE_DS_USE_SEND_RATE_SAMPLE ? 100000 : fallback);
    CHECK(timer->expire_time == 1200000);

    /* Client DS must not mistake request uploads for downstream capacity. */
    conn.conn_type = XQC_CONN_TYPE_CLIENT;
    CLOSE(xqc_conn_qoe_path_bw_bytesps(path), fallback);
    paths[1].path_send_bandwidth = 800000;
    paths[1].path_send_bandwidth_valid = XQC_TRUE;
    ctls[1].ctl_conn = &conn;
    ctls[1].ctl_path = &paths[1];
    xqc_timer_init(&ctls[1].path_timer_manager, &quiet_log, &ctls[1]);
    ctls[1].path_timer_manager.timer[XQC_TIMER_BANDWIDTH_CALCULATE].timeout_cb(
        XQC_TIMER_BANDWIDTH_CALCULATE, 1000000, &ctls[1]);
    CHECK(paths[1].path_send_sample_bytes == 0);
    CHECK(paths[1].path_send_bandwidth == 800000);
}

static void test_wrr_replenishment_and_retries(void)
{
    init();
    uint32_t p = xqc_wrr_credit_index(&conn);
    enqueue(0, 300);
    enqueue(1, 1200);
    CHECK(xqc_wrr_schedule(&conn, 1) == 1);
    CLOSE(conn.conn_qoe_sched.deficit[p][0], 300);
    CLOSE(conn.conn_qoe_sched.deficit[p][1], 600);

    enqueue(0, 300);
    rejected = 2;
    unsigned before = attempts;
    CHECK(xqc_wrr_schedule(&conn, 1) == 1);
    CHECK(attempts == before + 2);
    /* Replenish once per packet, including when the first choice is blocked. */
    CLOSE(conn.conn_qoe_sched.deficit[p][0], 600);
    CLOSE(conn.conn_qoe_sched.deficit[p][1], 1200);

    enqueue(0, 300);
    rejected = 3;
    CHECK(xqc_wrr_schedule(&conn, 1) == 0);
    CLOSE(conn.conn_qoe_sched.deficit[p][0], 1200);
    CLOSE(conn.conn_qoe_sched.deficit[p][1], 1800);
    /* An idle stream earns no additional credit. */
    xqc_list_del_init(&packets[1].po_list);
    rejected = 0;
    CHECK(xqc_wrr_schedule(&conn, 1) == 1);
    CLOSE(conn.conn_qoe_sched.deficit[p][0], 2100);
    CLOSE(conn.conn_qoe_sched.deficit[p][1], 1800);
}

static void test_wrr_weighted_packets(void)
{
    init();
    streams[0].stream_weight = .75;
    streams[1].stream_weight = .25;
    enqueue(0, 1200);
    enqueue(1, 1200);
    for (unsigned i = 0; i < 4000; ++i) {
        CHECK(xqc_wrr_schedule(&conn, 1) == 1);
        for (unsigned j = 0; j < 2; ++j) {
            if (xqc_list_empty(&streams[j].stream_send_queue)) enqueue(j, 1200);
        }
    }
    CLOSE(sent_bytes[0], 3000 * 1200);
    CLOSE(sent_bytes[1], 1000 * 1200);
}

static void test_policy_dispatch_and_queue_ownership(void)
{
    init();
    conn.conn_settings.mp_scheduler_t = 0;
    enqueue(0, 300);
    enqueue(1, 1200);
    test_weighted_schedule(&conn);
    CLOSE(sent_bytes[0], 300);
    CLOSE(sent_bytes[1], 1200);
    CLOSE(streams[0].stream_path_ratios[0], 0);
    CLOSE(streams[1].stream_path_ratios[1], 0);

    init();
    enqueue(0, 300);
    /* DS uses WRR when only one positive stream has queued data. */
    test_weighted_schedule(&conn);
    CLOSE(conn.conn_qoe_sched.deficit[xqc_wrr_credit_index(&conn)][0], 900);
    CLOSE(streams[0].stream_path_ratios[0], 0);

    init();
    enqueue(0, 300);
    enqueue(1, 1200);
    conn.conn_qoe_state.stream_size = 0;
    test_weighted_schedule(&conn);
    CHECK(conn.conn_qoe_sched.n == 0);
    CHECK(xqc_list_empty(&streams[0].stream_send_queue));
    CHECK(xqc_list_empty(&streams[1].stream_send_queue));
    CHECK(!xqc_list_empty(&send_queue.sndq_send_packets));
    CLOSE(sent_bytes[0] + sent_bytes[1], 0);
}

static void test_independent_paths(void)
{
    init();
    enqueue(0, 300);
    enqueue(1, 1200);
    CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 1);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], -150);
    CLOSE(conn.conn_qoe_sched.deficit[0][1], 150);
    CLOSE(conn.conn_qoe_sched.deficit[1][0], 0);
    CLOSE(conn.conn_qoe_sched.deficit[1][1], 0);
    enqueue(0, 300);
    CHECK(xqc_ds_schedule_path(&conn, &paths[1], 1) == 1);
    /* Path 1 has independent credit. */
    CLOSE(sent_bytes[0], 600);
    CLOSE(sent_bytes[1], 0);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], -150);
    CLOSE(conn.conn_qoe_sched.deficit[0][1], 150);
    CLOSE(conn.conn_qoe_sched.deficit[1][0], -150);
    CLOSE(conn.conn_qoe_sched.deficit[1][1], 150);
}

static void test_soft_eligibility(void)
{
    init();
    streams[0].stream_path_ratios[0] = 1;
    streams[1].stream_path_ratios[0] = 0;
    enqueue(0, 1200);
    enqueue(1, 1200);
    /* Zero-share stream is still an eligible candidate when the assigned
     * stream cannot transmit this packet. No borrowing flag is necessary. */
    rejected = 1;
    CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 1);
    CHECK(attempts == 2);
    CLOSE(sent_bytes[1], 1200);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], 1200);
    CLOSE(conn.conn_qoe_sched.deficit[0][1], -1200);
    rejected = 0;
    conn.conn_qoe_sched.deficit[0][0] = -100000;
    CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 1);
    CLOSE(sent_bytes[0], 1200);

    /* No positive alpha on the entire available path. */
    streams[0].stream_path_ratios[0] = 0;
    enqueue(0, 300);
    enqueue(1, 1200);
    CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 1);
}

static void test_failed_sends_and_idle(void)
{
    init();
    enqueue(0, 300);
    enqueue(1, 1200);
    rejected = 3;
    CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 0);
    CHECK(attempts == 2);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], 0);
    CLOSE(conn.conn_qoe_sched.deficit[0][1], 0);
    rejected = 0;
    xqc_list_del_init(&packets[1].po_list);
    CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 1);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], 0);
    CLOSE(conn.conn_qoe_sched.deficit[0][1], 0);
    enqueue(0, 300);
    cwnds[0] = paths[0].path_schedule_bytes;
    unsigned before = attempts;
    CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 0);
    CHECK(attempts == before);
    paths[1].app_path_status = XQC_APP_PATH_STATUS_FROZEN;
    CHECK(xqc_ds_schedule(&conn) == 0);
}

static void test_weighted_bytes(void)
{
    init();
    /* Video weights differ 4:1, but path weights are equal: .8*.25=.2*1. */
    streams[0].stream_weight = .8;
    streams[1].stream_weight = .2;
    streams[0].stream_path_ratios[0] = .25;
    streams[1].stream_path_ratios[0] = 1;
    cwnds[0] = 100000000;
    enqueue(0, 300);
    enqueue(1, 1200);
    for (unsigned i = 0; i < 10000; ++i) {
        CHECK(xqc_ds_schedule_path(&conn, &paths[0], 1) == 1);
        for (unsigned j = 0; j < 2; ++j) {
            if (xqc_list_empty(&streams[j].stream_send_queue)) enqueue(j, j ? 1200 : 300);
        }
    }
    double total = sent_bytes[0] + sent_bytes[1];
    CHECK(fabs(sent_bytes[0] - .5 * total) <= 1200);
    CLOSE(conn.conn_qoe_sched.deficit[0][0] + conn.conn_qoe_sched.deficit[0][1], 0);
    CLOSE(conn.conn_qoe_sched.deficit[1][0], 0);
    CLOSE(conn.conn_qoe_sched.deficit[1][1], 0);
}

static void test_backlog_and_single_usable_path(void)
{
    init();
    streams[0].stream_path_ratios[0] = 0;
    streams[0].stream_path_ratios[1] = 1;
    streams[1].stream_path_ratios[0] = 0;
    streams[1].stream_path_ratios[1] = 1;
    cwnds[1] = 0;
    enqueue(0, 300);
    enqueue(1, 1200);
    CHECK(xqc_conn_qoe_ratio_fallback_path(&conn, &streams[0]) == &paths[0]);
    CHECK(xqc_conn_qoe_drain_old_backlog(&conn, 1, XQC_TRUE) == 1);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], -150);
    CLOSE(conn.conn_qoe_sched.deficit[0][1], 150);
    enqueue(0, 300);
    CHECK(xqc_ds_schedule(&conn) == 2);
    CLOSE(sent_bytes[0], 600);
    CLOSE(sent_bytes[1], 1200);
    CLOSE(conn.conn_qoe_sched.deficit[1][0], 0);
}

static void test_sync_and_solver(void)
{
    init();
    conn.conn_qoe_sched.deficit[0][0] = -300;
    conn.conn_qoe_sched.deficit[1][0] = 100;
    conn.conn_qoe_state.allocation_version++;
    xqc_qoe_sched_sync(&conn);
    CLOSE(conn.conn_qoe_sched.deficit[0][0], -300);
    CLOSE(conn.conn_qoe_sched.deficit[1][0], 100);
    enqueue(0, 300);
    enqueue(1, 1200);
    test_weighted_schedule(&conn);
    CLOSE(sent_bytes[0], 300);
    CLOSE(sent_bytes[1], 1200);
    unsigned split = 0;
    for (unsigned i = 0; i < 2; ++i) {
        double a = streams[i].stream_path_ratios[0];
        double b = streams[i].stream_path_ratios[1];
        CLOSE(a + b, 1);
        if (a > XQC_QOE_EPS && b > XQC_QOE_EPS) split++;
    }
    CHECK(split <= 1);
}

static void prepare_solver(double w0, double w1, int video0, int video1,
                           double path0_share)
{
    static xqc_packet_out_t backlog[2][32];
    init();
    memset(backlog, 0, sizeof(backlog));
    streams[0].stream_weight = w0;
    streams[1].stream_weight = w1;
    streams[0].qoe_video_index = video0;
    streams[1].qoe_video_index = video1;
    ctls[0].ctl_srtt = 100000;
    ctls[1].ctl_srtt = 200000;
    cwnds[0] = (uint64_t)(path0_share * 100000 + .5);
    cwnds[1] = (uint64_t)((1 - path0_share) * 200000 + .5);
    /* Enough real packet entries to avoid the one-packet balance tolerance
     * making otherwise infeasible whole assignments admissible. */
    for (unsigned i = 0; i < 2; ++i) {
        for (unsigned j = 0; j < 32; ++j) {
            backlog[i][j].po_used_size = 1200;
            backlog[i][j].po_stream_frames[0] = (xqc_po_stream_frame_t){
                .ps_stream_id = streams[i].stream_id, .ps_is_used = 1,
                .ps_offset = 1200 * (j + 1), .ps_length = 1200,
            };
            xqc_list_add_tail(&backlog[i][j].po_list, &streams[i].stream_send_queue);
        }
    }
}

static void check_solver_balance(double rho)
{
    double share = 0;
    unsigned splits = 0;
    for (unsigned i = 0; i < 2; ++i) {
        double alpha = streams[i].stream_path_ratios[0];
        CLOSE(alpha + streams[i].stream_path_ratios[1], 1);
        share += streams[i].stream_weight * alpha;
        splits += alpha > XQC_QOE_EPS && 1 - alpha > XQC_QOE_EPS;
    }
    CLOSE(share, rho);
    CHECK(splits <= 1);
}

static void test_send_bandwidth_allocation(void)
{
    /* Same cwnd/SRTT, but sampled path rates differ by 3:1. */
    prepare_solver(.5, .5, 0, 1, .5);
    for (unsigned i = 0; i < 2; ++i) {
        ctls[i].ctl_conn = &conn;
        paths[i].path_send_bandwidth_valid = XQC_TRUE;
        paths[i].path_send_bandwidth = i == 0 ? 6000000 : 2000000;
    }
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    check_solver_balance(XQC_QOE_DS_USE_SEND_RATE_SAMPLE ? .75 : .5);
}

static void test_current_erb_priority(void)
{
    xqc_qoe_stream_item_t items[2] = {
        { .w = .4, .remaining_packets = 100 },
        { .w = .6, .remaining_packets = 100 },
    };
    double alpha[2] = {1, .5};
    double other_cost;
    /* A split preload has positive ERB, but contributes nothing when the
     * current video's target is whole. Legacy callers still aggregate. */
    CLOSE(xqc_qoe_candidate_erb_cost(items, 2, alpha, 1000000, .05,
                                    1200, XQC_TRUE, 0, &other_cost), 0);
    CHECK(other_cost > 0);
    CHECK(xqc_qoe_candidate_erb_cost(items, 2, alpha, 1000000, .05,
                                    1200, XQC_TRUE, 2, NULL) > 0);
    alpha[0] = .25;
    alpha[1] = 1;
    CHECK(xqc_qoe_candidate_erb_cost(items, 2, alpha, 1000000, .05,
                                    1200, XQC_TRUE, 0, &other_cost) > 0);
    CLOSE(other_cost, 0);
    CHECK(xqc_qoe_candidate_better(XQC_TRUE, 0, 100, 1, 1, 0, 0));
    CHECK(xqc_qoe_candidate_better(XQC_TRUE, 0, 1, 1, 0, 2, 0));
    CHECK(!xqc_qoe_candidate_better(XQC_TRUE, 0, 2, 0, 0, 1, 1));
}

static void test_lowest_video_target(void)
{
    /* Lower video index is on the larger QUIC stream ID and has less weight. */
    prepare_solver(.6, .4, 8, 3, .7);
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    CLOSE(streams[1].stream_path_ratios[0], 1);
    CLOSE(streams[0].stream_path_ratios[0], .5);
    check_solver_balance(.7);

    /* Recompute the protected video instead of retaining an old identity. */
    streams[0].qoe_video_index = 2;
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    CLOSE(streams[0].stream_path_ratios[0], 1);
    CLOSE(streams[1].stream_path_ratios[0], .25);
    check_solver_balance(.7);

    /* No video metadata: preserve aggregate ERB behavior. */
    prepare_solver(.6, .4, -1, -1, .7);
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    CLOSE(streams[0].stream_path_ratios[0], 1);
    CLOSE(streams[1].stream_path_ratios[0], .25);
    check_solver_balance(.7);
}

static void test_unavoidable_split(void)
{
    /* An 80% video cannot fit either 50% path while retaining capacity balance. */
    prepare_solver(.8, .2, 3, 8, .5);
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    CLOSE(streams[0].stream_path_ratios[0], .375);
    CLOSE(streams[1].stream_path_ratios[0], 1);
    check_solver_balance(.5);
}

static void test_other_erb_tie(void)
{
    /* Both placements of the current 20% video have zero ERB. Prefer the
     * one with lower preload ERB even when it changes the old assignment. */
    prepare_solver(.8, .2, 8, 3, .5);
    streams[0].stream_path_ratios[0] = .625;
    streams[0].stream_path_ratios[1] = .375;
    streams[1].stream_path_ratios[0] = 0;
    streams[1].stream_path_ratios[1] = 1;
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    CLOSE(streams[1].stream_path_ratios[0], 1);
    CLOSE(streams[0].stream_path_ratios[0], .375);
    check_solver_balance(.5);
}

static void test_all_erb_equal_tie(void)
{
    prepare_solver(.6, .4, 8, 3, .7);
    ctls[1].ctl_srtt = 100000;
    cwnds[1] = 30000; /* Same bandwidth ratio, equal OWD: all ERBs are zero. */
    streams[0].stream_path_ratios[0] = 1;
    streams[0].stream_path_ratios[1] = 0;
    streams[1].stream_path_ratios[0] = .25;
    streams[1].stream_path_ratios[1] = .75;
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    /* With both objective components equal, retain the old assignment. */
    CLOSE(streams[1].stream_path_ratios[0], .25);
    CLOSE(streams[0].stream_path_ratios[0], 1);
    check_solver_balance(.7);
}

static void test_two_level_hysteresis_threshold(void)
{
    CHECK(xqc_qoe_erb_allows_switch(90, 0, 100, 100)
          == (XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO <= .10));
    CHECK(xqc_qoe_erb_allows_switch(85, 200, 100, 100));
    CHECK(xqc_qoe_erb_allows_switch(80, 200, 100, 100));
    CHECK(xqc_qoe_erb_allows_switch(100, 90, 100, 100)
          == (XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO <= .10));
    CHECK(xqc_qoe_erb_allows_switch(100, 85, 100, 100));
    CHECK(xqc_qoe_erb_allows_switch(0, 90, 0, 100)
          == (XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO <= .10));
    CHECK(xqc_qoe_erb_allows_switch(0, 85, 0, 100));
    CHECK(!xqc_qoe_erb_allows_switch(1, 0, 0, 100));
    CHECK(!xqc_qoe_erb_allows_switch(0, 0, 0, 0));
    CHECK(xqc_qoe_erb_allows_switch(0, 100, 1, 0));
}

static void test_sticky_candidate_feasibility(void)
{
    xqc_qoe_stream_item_t items[2] = {{ .w = .6 }, { .w = .4 }};
    uint64_t choices[2] = {0, XQC_QOE_CHOICE_SPLIT};
    double alpha[2];
    CHECK(xqc_qoe_build_sticky_candidate(items, 2, choices, 0, 1,
                                         .7, 76800, 1200, alpha));
    CLOSE(alpha[0], 1);
    CLOSE(alpha[1], .25);
    CHECK(xqc_qoe_build_sticky_candidate(items, 2, choices, 0, 1,
                                         .75, 76800, 1200, alpha));
    CLOSE(alpha[0], 1);
    CLOSE(alpha[1], .375);
    CHECK(!xqc_qoe_build_sticky_candidate(items, 2, choices, 0, 1,
                                          .5, 76800, 1200, alpha));
    choices[1] = 1;
    CHECK(xqc_qoe_build_sticky_candidate(items, 2, choices, 0, 1,
                                         .601, 76800, 1200, alpha));
    CHECK(!xqc_qoe_build_sticky_candidate(items, 2, choices, 0, 1,
                                          .7, 76800, 1200, alpha));
    choices[0] = choices[1] = XQC_QOE_CHOICE_SPLIT;
    CHECK(!xqc_qoe_build_sticky_candidate(items, 2, choices, 0, 1,
                                          .7, 76800, 1200, alpha));
    choices[0] = 0;
    choices[1] = XQC_QOE_CHOICE_UNKNOWN;
    CHECK(!xqc_qoe_build_sticky_candidate(items, 2, choices, 0, 1,
                                          .7, 76800, 1200, alpha));
}

static void test_solver_hysteresis_both_dimensions(void)
{
    for (unsigned primary = 0; primary < 2; ++primary) {
        for (unsigned large_gain = 0; large_gain < 2; ++large_gain) {
            /* The dominant video's ERB drops about 8% or 19%. Make it
             * either the current video or a preload to exercise both gates. */
            double w = large_gain ? .9 : .96;
            prepare_solver(w, 1 - w, primary ? 3 : 8, primary ? 8 : 3, .5);
            double old_alpha = .5 / w;
            streams[0].stream_path_ratios[0] = old_alpha;
            streams[0].stream_path_ratios[1] = 1 - old_alpha;
            streams[1].stream_path_ratios[0] = 0;
            streams[1].stream_path_ratios[1] = 1;
            CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
            /* The 8%/19% gains straddle both the 10% and 15% gates. */
            CHECK(XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO == 0
                  || XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO == .10
                  || XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO == .15);
            xqc_bool_t switches = large_gain
                || XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO == 0;
            CLOSE(streams[0].stream_path_ratios[0],
                  switches ? (.5 - (1 - w)) / w : old_alpha);
            CLOSE(streams[1].stream_path_ratios[0], switches ? 1 : 0);
            check_solver_balance(.5);
        }
    }
    /* An infeasible old whole assignment must not freeze the solver even
     * though its zero current-video ERB cannot be improved by splitting. */
    prepare_solver(.8, .2, 3, 8, .5);
    streams[0].stream_path_ratios[0] = 1;
    streams[0].stream_path_ratios[1] = 0;
    streams[1].stream_path_ratios[0] = 0;
    streams[1].stream_path_ratios[1] = 1;
    CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
    CLOSE(streams[0].stream_path_ratios[0], .375);
    check_solver_balance(.5);
}

static void test_history_erb_formula(void)
{
    CLOSE(xqc_qoe_split_erb_cost(1, .5, 4800, 1, 1200, 4, 0), 1.0625);
    /* A known earlier slow packet replaces alpha-alpha^k by alpha for
     * the first two future slots, adding .5 + .25 to the old cost. */
    CLOSE(xqc_qoe_split_erb_cost(1, .5, 4800, 1, 1200, 4, .5), 1.8125);
    CLOSE(xqc_qoe_split_erb_cost(1, .5, 4800, 1, 1200, 4, 1), 2);
    CLOSE(xqc_qoe_split_erb_cost(1, 1, 4800, 1, 1200, 4, .5), 2);
    CLOSE(xqc_qoe_split_erb_cost(1, 0, 4800, 1, 1200, 4, .5), 0);
    CLOSE(xqc_qoe_split_erb_cost(1, 1, 4800, 1, 1200, 1, 100), 1);
    CLOSE(xqc_qoe_split_erb_cost(1, 1, 4800, 1, 1200, 4, 0), 0);
    CLOSE(xqc_qoe_split_erb_cost(1, .5, 4800, 0, 1200, 4, 1), 0);
}

static void prepare_history(unsigned stream_idx, unsigned path_idx,
                             xqc_usec_t sent_at)
{
    history_packet.po_sent_time = sent_at;
    history_packet.po_path_id = path_idx;
    history_packet.po_frame_types = XQC_FRAME_BIT_STREAM;
    history_packet.po_stream_frames[0] = (xqc_po_stream_frame_t){
        .ps_stream_id = streams[stream_idx].stream_id,
        .ps_offset = 0, .ps_length = 1200, .ps_is_used = 1,
    };
    xqc_list_add_tail(&history_packet.po_list,
                     &send_queue.sndq_unacked_packets[XQC_PNS_APP_DATA]);
}

static void test_history_collection(void)
{
    prepare_solver(.5, .5, 3, 8, .5);
    xqc_qoe_stream_item_t item = { .stream = &streams[0], .w = .5 };
    xqc_conn_qoe_measure_stream_backlog(&item, 1200);
    CHECK(item.next_offset == 1200);
    prepare_history(0, 1, 1000000);
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, .015);
    conn.conn_qoe_state.allocation_version++;
    xqc_qoe_sched_sync(&conn);
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, .015);
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1020000);
    CLOSE(item.history_block_seconds, 0);
    history_packet.po_acked = 1;
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, 0);
    history_packet.po_acked = 0;
    history_packet.po_stream_frames[0].ps_offset = 2400;
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, 0);
    history_packet.po_stream_frames[0].ps_offset = 0;
    history_packet.po_stream_frames[0].ps_stream_id = streams[1].stream_id;
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, 0);
    history_packet.po_stream_frames[0].ps_stream_id = streams[0].stream_id;
    history_packet.po_path_id = 0;
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, 0);
    xqc_list_del_init(&history_packet.po_list);
    xqc_list_add_tail(&history_packet.po_list,
                     &paths[1].path_schedule_buf[XQC_SEND_TYPE_NORMAL]);
    history_packet.po_sent_time = 0;
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, .020);
    history_packet.po_origin = &packets[0];
    xqc_conn_qoe_measure_send_history(&conn, &item, 1, &paths[1],
                                    10000, 30000, 1005000);
    CLOSE(item.history_block_seconds, 0);
}

static void test_history_with_two_level_hysteresis(void)
{
    for (unsigned slow = 0; slow < 2; ++slow) {
        for (unsigned affected = 0; affected < 2; ++affected) {
            unsigned fast = 1 - slow;
            prepare_solver(.5, .5, 3, 8, .5);
            ctls[fast].ctl_srtt = 100000;
            ctls[slow].ctl_srtt = 200000;
            cwnds[fast] = 50000;
            cwnds[slow] = 100000;
            prepare_history(affected, slow, test_clock());
            for (unsigned i = 0; i < 2; ++i) {
                streams[i].stream_path_ratios[fast] = i == affected ? 1 : 0;
                streams[i].stream_path_ratios[slow] = i == affected ? 0 : 1;
            }
            /* Enabling history moves the affected stream to the slow path.
             * Disabling it retains the old assignment: both costs are zero.
             * Check both objective dimensions and both slow-path identities. */
            CHECK(xqc_ds_compute_path_ratios(&conn) == 0);
            CLOSE(streams[affected].stream_path_ratios[slow],
                  XQC_QOE_DS_USE_SEND_HISTORY ? 1 : 0);
            CLOSE(streams[1 - affected].stream_path_ratios[fast],
                  XQC_QOE_DS_USE_SEND_HISTORY ? 1 : 0);
            check_solver_balance(.5);
        }
    }
}

static void test_history_hysteresis_threshold(void)
{
    /* A 1% historical improvement switches with the zero gate, but not 15%. */
    double old_cost = xqc_qoe_split_erb_cost(1, 1, 48000, 1, 1200, 40, 1);
    double small_gain = xqc_qoe_split_erb_cost(1, .99, 48000, 1, 1200, 40, 1);
    CHECK(small_gain < old_cost && small_gain > old_cost * .85);
    CHECK(xqc_qoe_erb_allows_switch(small_gain, 0, old_cost, 0)
          == (XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO <= .01));
    CHECK(xqc_qoe_erb_allows_switch(0, small_gain, 0, old_cost)
          == (XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO <= .01));
}

int main(int argc, char **argv)
{
    xqc_monotonic_timestamp = test_clock;
    if (argc == 2 && strcmp(argv[1], "--history-only") == 0) {
        test_history_erb_formula();
        test_history_collection();
        test_history_with_two_level_hysteresis();
        printf("DS send-history tests passed (enabled=%d)\n",
               XQC_QOE_DS_USE_SEND_HISTORY);
        return 0;
    }
    test_send_bandwidth_timer();
    test_send_bandwidth_allocation();
    test_independent_paths();
    test_wrr_replenishment_and_retries();
    test_wrr_weighted_packets();
    test_policy_dispatch_and_queue_ownership();
    test_soft_eligibility();
    test_failed_sends_and_idle();
    test_weighted_bytes();
    test_backlog_and_single_usable_path();
    test_sync_and_solver();
    test_current_erb_priority();
    test_lowest_video_target();
    test_unavoidable_split();
    test_other_erb_tie();
    test_all_erb_equal_tie();
    test_two_level_hysteresis_threshold();
    test_sticky_candidate_feasibility();
    test_solver_hysteresis_both_dimensions();
    test_history_erb_formula();
    test_history_collection();
    test_history_with_two_level_hysteresis();
    test_history_hysteresis_threshold();
    puts("WRR, DS path soft scheduling and current-video ERB: 23 test groups passed");
    return 0;
}
