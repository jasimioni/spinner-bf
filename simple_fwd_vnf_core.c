/*
 * Copyright (c) 2021-2024 NVIDIA CORPORATION AND AFFILIATES.  All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright notice, this list of
 *       conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright notice, this list of
 *       conditions and the following disclaimer in the documentation and/or other materials
 *       provided with the distribution.
 *     * Neither the name of the NVIDIA CORPORATION nor the names of its contributors may be used
 *       to endorse or promote products derived from this software without specific prior written
 *       permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL NVIDIA CORPORATION BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TOR (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <sys/time.h>
#include <inttypes.h>
#include <sys/types.h>
#include <sys/queue.h>
#include <netinet/in.h>
#include <setjmp.h>
#include <stdarg.h>
#include <ctype.h>
#include <errno.h>
#include <stdbool.h>
#include <math.h>
#include <pthread.h>
#include <unistd.h>

#include <rte_eal.h>
#include <rte_common.h>
#include <rte_malloc.h>
#include <rte_ether.h>
#include <rte_ethdev.h>
#include <rte_mempool.h>
#include <rte_mbuf.h>
#include <rte_net.h>
#include <rte_flow.h>
#include <rte_ip.h>
#include <rte_tcp.h>
#include <rte_udp.h>

#include <doca_argp.h>
#include <doca_flow.h>
#include <doca_log.h>

#include <dpdk_utils.h>
#include <utils.h>

#include "simple_fwd_ft.h"
#include "simple_fwd_port.h"
#include "simple_fwd_vnf_core.h"

DOCA_LOG_REGISTER(SIMPLE_FWD_VNF : Core);

#define VNF_PKT_L2(M) rte_pktmbuf_mtod(M, uint8_t *) /* A marco that points to the start of the data in the mbuf */
#define VNF_PKT_LEN(M) rte_pktmbuf_pkt_len(M)	     /* A marco that returns the length of the packet */
#define VNF_RX_BURST_SIZE (32)			     /* Burst size of packets to read, RX burst read size */

#define SPINNER_MAX_TRACKED_FLOWS (8192)
#define SPINNER_CLUSTER_COUNT (3)
#define SPINNER_PRINT_INTERVAL_SEC (5)
#define SPINNER_FLOW_IDLE_TIMEOUT_SEC (10)
#define SPINNER_FLOW_SWEEP_INTERVAL_SEC (10)
#define SPINNER_DEFAULT_CLUSTER_DISTANCE (50000)

/* Flag for forcing lcores to stop processing packets, and gracefully terminate the application */
static volatile bool force_quit;

/* Parameters used by each core */
struct vnf_per_core_params {
	int ports[NUM_OF_PORTS];  /* Ports identifiers */
	int queues[NUM_OF_PORTS]; /* Queue mapped for the core running */
	bool used;		  /* Whether the core is used or not */
};

/* per core parameters */
static struct vnf_per_core_params core_params_arr[RTE_MAX_LCORE];

struct spinner_flow_key {
	uint32_t src_ip;
	uint32_t dst_ip;
	uint16_t src_port;
	uint16_t dst_port;
	uint8_t protocol;
};

struct spinner_flow_entry {
	bool used;
	struct spinner_flow_key key;
	uint64_t packet_count;
	uint64_t total_bytes;
	uint64_t first_seen_ns;
	uint64_t last_seen_ns;
	double avg_pkt_size;
	double avg_ipg_ns;
	uint8_t cluster;
};

struct spinner_cluster_state {
	bool initialized;
	uint64_t samples;
	double avg_pkt_size;
	double avg_ipg_ns;
};

static struct spinner_flow_entry spinner_flow_table[SPINNER_MAX_TRACKED_FLOWS];
static struct spinner_cluster_state spinner_clusters[SPINNER_CLUSTER_COUNT];
static pthread_mutex_t spinner_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_t spinner_printer_thread;
static bool spinner_printer_started;
static uint32_t spinner_cluster_distance = SPINNER_DEFAULT_CLUSTER_DISTANCE;

static uint64_t spinner_now_ns(void)
{
	uint64_t tsc_hz = rte_get_tsc_hz();

	if (tsc_hz == 0)
		return 0;

	return (rte_get_tsc_cycles() * 1000000000ULL) / tsc_hz;
}

static uint32_t spinner_hash_key(const struct spinner_flow_key *key)
{
	uint32_t hash = 2166136261u;

	hash = (hash ^ key->src_ip) * 16777619u;
	hash = (hash ^ key->dst_ip) * 16777619u;
	hash = (hash ^ key->src_port) * 16777619u;
	hash = (hash ^ key->dst_port) * 16777619u;
	hash = (hash ^ key->protocol) * 16777619u;

	return hash;
}

static bool spinner_flow_key_equal(const struct spinner_flow_key *left, const struct spinner_flow_key *right)
{
	return left->src_ip == right->src_ip && left->dst_ip == right->dst_ip && left->src_port == right->src_port &&
	       left->dst_port == right->dst_port && left->protocol == right->protocol;
}

static bool spinner_extract_flow_key(struct rte_mbuf *mbuf, struct spinner_flow_key *key, uint16_t *pkt_len)
{
	uint16_t length;
	struct rte_ether_hdr *eth_hdr;
	struct rte_ipv4_hdr *ipv4_hdr;
	uint8_t ihl;
	uint8_t *l4_hdr;

	length = rte_pktmbuf_pkt_len(mbuf);
	if (length < sizeof(struct rte_ether_hdr) + sizeof(struct rte_ipv4_hdr))
		return false;

	eth_hdr = rte_pktmbuf_mtod(mbuf, struct rte_ether_hdr *);
	if (rte_be_to_cpu_16(eth_hdr->ether_type) != RTE_ETHER_TYPE_IPV4)
		return false;

	ipv4_hdr = (struct rte_ipv4_hdr *)(rte_pktmbuf_mtod(mbuf, char *) + sizeof(struct rte_ether_hdr));
	ihl = (ipv4_hdr->version_ihl & 0x0F) * 4;
	if (ihl < sizeof(struct rte_ipv4_hdr))
		return false;
	if (length < sizeof(struct rte_ether_hdr) + ihl)
		return false;

	memset(key, 0, sizeof(*key));
	key->src_ip = ipv4_hdr->src_addr;
	key->dst_ip = ipv4_hdr->dst_addr;
	key->protocol = ipv4_hdr->next_proto_id;

	l4_hdr = ((uint8_t *)ipv4_hdr) + ihl;
	if (key->protocol == IPPROTO_TCP) {
		struct rte_tcp_hdr *tcp_hdr;

		if (length < sizeof(struct rte_ether_hdr) + ihl + sizeof(struct rte_tcp_hdr))
			return false;
		tcp_hdr = (struct rte_tcp_hdr *)l4_hdr;
		key->src_port = rte_be_to_cpu_16(tcp_hdr->src_port);
		key->dst_port = rte_be_to_cpu_16(tcp_hdr->dst_port);
	} else if (key->protocol == IPPROTO_UDP) {
		struct rte_udp_hdr *udp_hdr;

		if (length < sizeof(struct rte_ether_hdr) + ihl + sizeof(struct rte_udp_hdr))
			return false;
		udp_hdr = (struct rte_udp_hdr *)l4_hdr;
		key->src_port = rte_be_to_cpu_16(udp_hdr->src_port);
		key->dst_port = rte_be_to_cpu_16(udp_hdr->dst_port);
	} else if (key->protocol != IPPROTO_ICMP) {
		return false;
	}

	*pkt_len = length;
	return true;
}

static double spinner_cluster_distance_calc(double avg_pkt_size, double avg_ipg_ns, const struct spinner_cluster_state *cluster)
{
	double pkt_size_delta = fabs(avg_pkt_size - cluster->avg_pkt_size);
	double ipg_delta = fabs(avg_ipg_ns - cluster->avg_ipg_ns);

	return pkt_size_delta + ipg_delta;
}

static uint8_t spinner_assign_cluster(struct spinner_flow_entry *entry)
{
	uint8_t i;
	uint8_t first_uninitialized = SPINNER_CLUSTER_COUNT;
	uint8_t nearest_cluster = 0;
	uint8_t initialized = 0;
	double min_distance = 0;
	bool has_nearest = false;

	for (i = 0; i < SPINNER_CLUSTER_COUNT; i++) {
		double distance;

		if (!spinner_clusters[i].initialized) {
			if (first_uninitialized == SPINNER_CLUSTER_COUNT)
				first_uninitialized = i;
			continue;
		}

		initialized++;
		distance = spinner_cluster_distance_calc(entry->avg_pkt_size, entry->avg_ipg_ns, &spinner_clusters[i]);
		if (!has_nearest || distance < min_distance) {
			has_nearest = true;
			min_distance = distance;
			nearest_cluster = i;
		}
	}

	if (first_uninitialized != SPINNER_CLUSTER_COUNT &&
	    (!has_nearest || min_distance > (double)spinner_cluster_distance)) {
		nearest_cluster = first_uninitialized;
		spinner_clusters[nearest_cluster].initialized = true;
		spinner_clusters[nearest_cluster].samples = 0;
		spinner_clusters[nearest_cluster].avg_pkt_size = entry->avg_pkt_size;
		spinner_clusters[nearest_cluster].avg_ipg_ns = entry->avg_ipg_ns;
	} else if (!has_nearest) {
		nearest_cluster = 0;
		spinner_clusters[nearest_cluster].initialized = true;
		spinner_clusters[nearest_cluster].samples = 0;
		spinner_clusters[nearest_cluster].avg_pkt_size = entry->avg_pkt_size;
		spinner_clusters[nearest_cluster].avg_ipg_ns = entry->avg_ipg_ns;
	} else if (initialized == SPINNER_CLUSTER_COUNT || min_distance <= (double)spinner_cluster_distance) {
		/* assign to nearest existing cluster */
	}

	spinner_clusters[nearest_cluster].samples++;
	spinner_clusters[nearest_cluster].avg_pkt_size +=
		(entry->avg_pkt_size - spinner_clusters[nearest_cluster].avg_pkt_size) /
		(double)spinner_clusters[nearest_cluster].samples;
	spinner_clusters[nearest_cluster].avg_ipg_ns +=
		(entry->avg_ipg_ns - spinner_clusters[nearest_cluster].avg_ipg_ns) /
		(double)spinner_clusters[nearest_cluster].samples;

	entry->cluster = nearest_cluster;
	return nearest_cluster;
}

static void spinner_recalculate_clusters_locked(void)
{
	uint32_t i;

	memset(spinner_clusters, 0, sizeof(spinner_clusters));
	for (i = 0; i < SPINNER_MAX_TRACKED_FLOWS; i++) {
		if (!spinner_flow_table[i].used)
			continue;

		spinner_assign_cluster(&spinner_flow_table[i]);
	}
}

static uint32_t spinner_cleanup_stale_flows_locked(uint64_t now_ns)
{
	uint32_t i;
	uint32_t removed = 0;
	uint64_t timeout_ns = SPINNER_FLOW_IDLE_TIMEOUT_SEC * 1000000000ULL;

	for (i = 0; i < SPINNER_MAX_TRACKED_FLOWS; i++) {
		struct spinner_flow_entry *entry = &spinner_flow_table[i];

		if (!entry->used)
			continue;

		if (now_ns <= entry->last_seen_ns)
			continue;

		if (now_ns - entry->last_seen_ns < timeout_ns)
			continue;

		memset(entry, 0, sizeof(*entry));
		removed++;
	}

	if (removed > 0)
		spinner_recalculate_clusters_locked();

	return removed;
}

static const char *spinner_protocol_to_string(uint8_t protocol)
{
	if (protocol == IPPROTO_TCP)
		return "TCP";
	if (protocol == IPPROTO_UDP)
		return "UDP";
	if (protocol == IPPROTO_ICMP)
		return "ICMP";
	return "OTHER";
}

static void spinner_format_ipv4(uint32_t be_ip, char *out, size_t out_len)
{
	uint32_t ip = rte_be_to_cpu_32(be_ip);

	snprintf(out, out_len, "%" PRIu32 ".%" PRIu32 ".%" PRIu32 ".%" PRIu32, (ip >> 24) & 0xFF, (ip >> 16) & 0xFF,
		 (ip >> 8) & 0xFF, ip & 0xFF);
}

static void spinner_track_packet(struct rte_mbuf *mbuf)
{
	struct spinner_flow_key key;
	uint16_t pkt_len;
	uint64_t now_ns;
	uint32_t idx;
	uint32_t i;
	int32_t free_slot = -1;
	struct spinner_flow_entry *entry = NULL;

	if (!spinner_extract_flow_key(mbuf, &key, &pkt_len))
		return;

	now_ns = spinner_now_ns();
	idx = spinner_hash_key(&key) % SPINNER_MAX_TRACKED_FLOWS;

	pthread_mutex_lock(&spinner_lock);
	for (i = 0; i < SPINNER_MAX_TRACKED_FLOWS; i++) {
		uint32_t slot = (idx + i) % SPINNER_MAX_TRACKED_FLOWS;

		if (!spinner_flow_table[slot].used) {
			free_slot = (int32_t)slot;
			break;
		}

		if (spinner_flow_key_equal(&spinner_flow_table[slot].key, &key)) {
			entry = &spinner_flow_table[slot];
			break;
		}
	}

	if (entry == NULL && free_slot < 0) {
		pthread_mutex_unlock(&spinner_lock);
		DOCA_LOG_WARN("Flow tracker table is full, packet ignored");
		return;
	}

	if (entry == NULL) {
		entry = &spinner_flow_table[free_slot];
		memset(entry, 0, sizeof(*entry));
		entry->used = true;
		entry->key = key;
		entry->first_seen_ns = now_ns;
		entry->last_seen_ns = now_ns;
		entry->packet_count = 1;
		entry->total_bytes = pkt_len;
		entry->avg_pkt_size = (double)pkt_len;
		entry->avg_ipg_ns = 0.0;
	} else {
		entry->packet_count++;
		entry->total_bytes += pkt_len;
		entry->last_seen_ns = now_ns;
		entry->avg_pkt_size = (double)entry->total_bytes / (double)entry->packet_count;
		if (entry->packet_count > 1 && now_ns > entry->first_seen_ns) {
			entry->avg_ipg_ns = (double)(now_ns - entry->first_seen_ns) / (double)(entry->packet_count - 1);
		}
	}

	spinner_assign_cluster(entry);
	pthread_mutex_unlock(&spinner_lock);
}

static void *spinner_print_thread(void *arg)
{
	uint32_t i;
	uint64_t last_cleanup_ns;

	(void)arg;
	last_cleanup_ns = spinner_now_ns();

	while (!force_quit) {
		uint64_t now_ns;

		sleep(SPINNER_PRINT_INTERVAL_SEC);
		if (force_quit)
			break;
		now_ns = spinner_now_ns();

		pthread_mutex_lock(&spinner_lock);
		if (now_ns > last_cleanup_ns &&
		    now_ns - last_cleanup_ns >= (SPINNER_FLOW_SWEEP_INTERVAL_SEC * 1000000000ULL)) {
			uint32_t removed = spinner_cleanup_stale_flows_locked(now_ns);

			if (removed > 0)
				DOCA_LOG_INFO("Removed %u stale flow(s), clusters recalculated", removed);
			last_cleanup_ns = now_ns;
		}

		DOCA_LOG_INFO("=== Spinner flow snapshot (cluster_distance=%u) ===", spinner_cluster_distance);
		for (i = 0; i < SPINNER_MAX_TRACKED_FLOWS; i++) {
			char src_ip[16];
			char dst_ip[16];
			struct spinner_flow_entry *entry = &spinner_flow_table[i];

			if (!entry->used)
				continue;

			spinner_format_ipv4(entry->key.src_ip, src_ip, sizeof(src_ip));
			spinner_format_ipv4(entry->key.dst_ip, dst_ip, sizeof(dst_ip));
			DOCA_LOG_INFO(
				"Flow %s:%u -> %s:%u proto=%s | IPG(ns)=%.2f | AvgPktSize=%.2f | cluster=%u",
				src_ip,
				entry->key.src_port,
				dst_ip,
				entry->key.dst_port,
				spinner_protocol_to_string(entry->key.protocol),
				entry->avg_ipg_ns,
				entry->avg_pkt_size,
				entry->cluster);
		}
		pthread_mutex_unlock(&spinner_lock);
	}

	return NULL;
}

static void spinner_start_print_thread(void)
{
	if (spinner_printer_started)
		return;

	DOCA_LOG_INFO(
		"Starting spinner flow monitor: print_interval=%us, stale_timeout=%us, sweep_interval=%us, cluster_distance=%u",
		SPINNER_PRINT_INTERVAL_SEC,
		SPINNER_FLOW_IDLE_TIMEOUT_SEC,
		SPINNER_FLOW_SWEEP_INTERVAL_SEC,
		spinner_cluster_distance);

	if (pthread_create(&spinner_printer_thread, NULL, spinner_print_thread, NULL) != 0) {
		DOCA_LOG_ERR("Failed to start spinner print thread: %s", strerror(errno));
		return;
	}

	spinner_printer_started = true;
}

static void spinner_stop_print_thread(void)
{
	if (!spinner_printer_started)
		return;

	pthread_join(spinner_printer_thread, NULL);
	spinner_printer_started = false;
}

/*
 * Adjust the mbuf pointer, to point on the packet's raw data
 *
 * @m [in]: DPDK structure represent the packet received
 * @pinfo [in]: packet info representation  in the application
 */
static void vnf_adjust_mbuf(struct rte_mbuf *m, struct simple_fwd_pkt_info *pinfo)
{
	int diff = pinfo->outer.l2 - VNF_PKT_L2(m);

	rte_pktmbuf_adj(m, diff);
}

/*
 * Process received packets, mainly retrieving packet's key, then checking if there is an entry found
 * matching the generated key, in the entries table.
 * If no entry found, the function will create and add new one.
 * In addition, this function handles aging as well
 *
 * @mbuf [in]: DPDK structure represent the packet received
 * @queue_id [in]: Queue ID
 * @vnf [in]: Holder for all functions pointers used by the application
 */
static void simple_fwd_process_offload(struct rte_mbuf *mbuf, uint16_t queue_id, struct app_vnf *vnf)
{
	struct simple_fwd_pkt_info pinfo;
	struct rte_ipv4_hdr *ipv4_hdr;
	uint8_t *src_ip, *dst_ip;

	memset(&pinfo, 0, sizeof(struct simple_fwd_pkt_info));
	if (simple_fwd_parse_packet(VNF_PKT_L2(mbuf), VNF_PKT_LEN(mbuf), &pinfo))
		return;
	pinfo.orig_data = mbuf;
	pinfo.orig_port_id = mbuf->port;
	pinfo.pipe_queue = queue_id;
	pinfo.rss_hash = mbuf->hash.rss;
	if (pinfo.outer.l3_type != IPV4)
		return;

	ipv4_hdr = (struct rte_ipv4_hdr *)pinfo.outer.l3;
	src_ip = (uint8_t *)&ipv4_hdr->src_addr;
	dst_ip = (uint8_t *)&ipv4_hdr->dst_addr;
	
	// DOCA_LOG_INFO("Packet seen on Port %u | Src IP: %u.%u.%u.%u -> Dst IP: %u.%u.%u.%u",
	//	      pinfo.orig_port_id,
	//	      src_ip[0], src_ip[1], src_ip[2], src_ip[3],
	//	      dst_ip[0], dst_ip[1], dst_ip[2], dst_ip[3]);

	vnf->vnf_process_pkt(&pinfo);
	vnf_adjust_mbuf(mbuf, &pinfo);
}

int simple_fwd_process_pkts(void *process_pkts_params)
{
	int result;
	uint64_t cur_tsc, last_tsc;
	struct rte_mbuf *mbufs[VNF_RX_BURST_SIZE];
	uint16_t j, nb_rx, queue_id;
	uint32_t port_id = 0, core_id = rte_lcore_id();
	struct vnf_per_core_params *params = &core_params_arr[core_id];
	struct simple_fwd_config *app_config = ((struct simple_fwd_process_pkts_params *)process_pkts_params)->cfg;
	struct app_vnf *vnf = ((struct simple_fwd_process_pkts_params *)process_pkts_params)->vnf;

	if (!params->used) {
		DOCA_LOG_DBG("Core %u nothing need to do", core_id);
		return 0;
	}
	if (app_config->cluster_distance > 0)
		spinner_cluster_distance = app_config->cluster_distance;
	if (core_id == rte_get_main_lcore())
		spinner_start_print_thread();

	DOCA_LOG_TRC("Core %u process queue %u start", core_id, params->queues[0]);
	last_tsc = rte_rdtsc();
	while (!force_quit) {
		if (core_id == rte_get_main_lcore()) {
			cur_tsc = rte_rdtsc();
			if (cur_tsc > last_tsc + app_config->stats_timer) {
				result = vnf->vnf_dump_stats(0);
				if (result != 0)
					return result;
				last_tsc = cur_tsc;
			}
		}
		for (port_id = 0; port_id < NUM_OF_PORTS; port_id++) {
			queue_id = params->queues[port_id];
			nb_rx = rte_eth_rx_burst(port_id, queue_id, mbufs, VNF_RX_BURST_SIZE);
			for (j = 0; j < nb_rx; j++) {
				spinner_track_packet(mbufs[j]);

				if (app_config->hw_offload)
					simple_fwd_process_offload(mbufs[j], queue_id, vnf);
				if (app_config->rx_only)
					rte_pktmbuf_free(mbufs[j]);
				else
					rte_eth_tx_burst(port_id ^ 1, queue_id, &mbufs[j], 1);
			}
			if (app_config->age_thread)
				vnf->vnf_flow_age(port_id, queue_id);
		}
	}
	return 0;
}

void simple_fwd_process_pkts_stop(void)
{
	force_quit = true;
	spinner_stop_print_thread();
}

/*
 * Callback function for setting time stats dump
 *
 * @param [in]: time for dumping stats
 * @config [out]: application configuration for setting the time
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t stats_callback(void *param, void *config)
{
	struct simple_fwd_config *app_config = (struct simple_fwd_config *)config;

	app_config->stats_timer = *(int *)param;
	DOCA_LOG_DBG("Set stats_timer:%lu", app_config->stats_timer);
	return DOCA_SUCCESS;
}

/*
 * Callback function for setting number of queues
 *
 * @param [in]: number of queues to set
 * @config [out]: application configuration for setting the number of queues
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t nr_queues_callback(void *param, void *config)
{
	struct simple_fwd_config *app_config = (struct simple_fwd_config *)config;
	int nr_queues = *(int *)param;

	if (nr_queues < 2) {
		DOCA_LOG_ERR("Invalid nr_queues should >= 2");
		return DOCA_ERROR_INVALID_VALUE;
	}
	app_config->dpdk_cfg->port_config.nb_queues = nr_queues;
	app_config->dpdk_cfg->port_config.rss_support = 1;
	DOCA_LOG_DBG("Set nr_queues:%u", nr_queues);
	return DOCA_SUCCESS;
}

/*
 * Callback function for setting the "rx-only" mode, where the application only receives packets
 *
 * @param [in]: parameter indicates whther or not to set the "rx-only" mode
 * @config [out]: application configuration to set the "rx-only" mode
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t rx_only_callback(void *param, void *config)
{
	struct simple_fwd_config *app_config = (struct simple_fwd_config *)config;

	app_config->rx_only = *(bool *)param ? 1 : 0;
	DOCA_LOG_DBG("Set rx_only:%u", app_config->rx_only);
	return DOCA_SUCCESS;
}

/*
 * Callback function for the HW offload
 *
 * @param [in]: parameter indicates whther or not to set the HW offload
 * @config [out]: application configuration to set the HW offload
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t hw_offload_callback(void *param, void *config)
{
	struct simple_fwd_config *app_config = (struct simple_fwd_config *)config;

	app_config->hw_offload = *(bool *)param ? 1 : 0;
	DOCA_LOG_DBG("Set hw_offload:%u", app_config->hw_offload);
	return DOCA_SUCCESS;
}

/*
 * Callback function for setting the hairpin usage
 *
 * @param [in]: parameter indicates whther or not to use hairpin queues
 * @config [out]: application configuration to set hairpin usage
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t hairpinq_callback(void *param, void *config)
{
	struct simple_fwd_config *app_config = (struct simple_fwd_config *)config;

	app_config->is_hairpin = *(bool *)param;
	DOCA_LOG_DBG("Set is_hairpin:%u", app_config->is_hairpin);
	return DOCA_SUCCESS;
}

/*
 * Callback function for setting dedicated thread for aging handling
 *
 * @param [in]: parameter indicates whther or not to use dedicated thread for aging
 * @config [out]: application configuration to set the usage of a dedicated thread for aged flows
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t age_thread_callback(void *param, void *config)
{
	struct simple_fwd_config *app_config = (struct simple_fwd_config *)config;

	app_config->age_thread = *(bool *)param;
	DOCA_LOG_DBG("Set age_thread:%s", app_config->age_thread ? "true" : "false");
	return DOCA_SUCCESS;
}

/*
 * Callback function for setting clustering distance threshold
 *
 * @param [in]: distance threshold for assigning to an existing cluster
 * @config [out]: application configuration to set clustering distance
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t cluster_distance_callback(void *param, void *config)
{
	struct simple_fwd_config *app_config = (struct simple_fwd_config *)config;
	int cluster_distance = *(int *)param;

	if (cluster_distance <= 0) {
		DOCA_LOG_ERR("Invalid cluster-distance value, must be > 0");
		return DOCA_ERROR_INVALID_VALUE;
	}

	app_config->cluster_distance = (uint32_t)cluster_distance;
	DOCA_LOG_DBG("Set cluster_distance:%u", app_config->cluster_distance);
	return DOCA_SUCCESS;
}

/*
 * Registers all flags used by the application for DOCA argument parser, so that when parsing
 * it can be parsed accordingly
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
doca_error_t register_simple_fwd_params(void)
{
	doca_error_t result;
	struct doca_argp_param *stats_param, *nr_queues_param, *rx_only_param, *hw_offload_param;
	struct doca_argp_param *hairpinq_param, *age_thread_param, *cluster_distance_param;

	/* Create and register stats timer param */
	result = doca_argp_param_create(&stats_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create ARGP param: %s", doca_error_get_descr(result));
		return result;
	}
	doca_argp_param_set_short_name(stats_param, "t");
	doca_argp_param_set_long_name(stats_param, "stats-timer");
	doca_argp_param_set_arguments(stats_param, "<time>");
	doca_argp_param_set_description(stats_param, "Set interval to dump stats information");
	doca_argp_param_set_callback(stats_param, stats_callback);
	doca_argp_param_set_type(stats_param, DOCA_ARGP_TYPE_INT);
	result = doca_argp_register_param(stats_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register program param: %s", doca_error_get_descr(result));
		return result;
	}

	/* Create and register queues number param */
	result = doca_argp_param_create(&nr_queues_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create ARGP param: %s", doca_error_get_descr(result));
		return result;
	}
	doca_argp_param_set_short_name(nr_queues_param, "q");
	doca_argp_param_set_long_name(nr_queues_param, "nr-queues");
	doca_argp_param_set_arguments(nr_queues_param, "<num>");
	doca_argp_param_set_description(nr_queues_param, "Set queues number");
	doca_argp_param_set_callback(nr_queues_param, nr_queues_callback);
	doca_argp_param_set_type(nr_queues_param, DOCA_ARGP_TYPE_INT);
	result = doca_argp_register_param(nr_queues_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register program param: %s", doca_error_get_descr(result));
		return result;
	}

	/* Create and register RX only param */
	result = doca_argp_param_create(&rx_only_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create ARGP param: %s", doca_error_get_descr(result));
		return result;
	}
	doca_argp_param_set_short_name(rx_only_param, "r");
	doca_argp_param_set_long_name(rx_only_param, "rx-only");
	doca_argp_param_set_description(rx_only_param, "Set rx only");
	doca_argp_param_set_callback(rx_only_param, rx_only_callback);
	doca_argp_param_set_type(rx_only_param, DOCA_ARGP_TYPE_BOOLEAN);
	result = doca_argp_register_param(rx_only_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register program param: %s", doca_error_get_descr(result));
		return result;
	}

	/* Create and register HW offload param */
	result = doca_argp_param_create(&hw_offload_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create ARGP param: %s", doca_error_get_descr(result));
		return result;
	}
	doca_argp_param_set_short_name(hw_offload_param, "o");
	doca_argp_param_set_long_name(hw_offload_param, "hw-offload");
	doca_argp_param_set_description(hw_offload_param, "Set PCI address of the RXP engine to use");
	doca_argp_param_set_callback(hw_offload_param, hw_offload_callback);
	doca_argp_param_set_type(hw_offload_param, DOCA_ARGP_TYPE_BOOLEAN);
	result = doca_argp_register_param(hw_offload_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register program param: %s", doca_error_get_descr(result));
		return result;
	}

	/* Create and register hairpin queue param */
	result = doca_argp_param_create(&hairpinq_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create ARGP param: %s", doca_error_get_descr(result));
		return result;
	}
	doca_argp_param_set_short_name(hairpinq_param, "hq");
	doca_argp_param_set_long_name(hairpinq_param, "hairpinq");
	doca_argp_param_set_description(hairpinq_param, "Set forwarding to hairpin queue");
	doca_argp_param_set_callback(hairpinq_param, hairpinq_callback);
	doca_argp_param_set_type(hairpinq_param, DOCA_ARGP_TYPE_BOOLEAN);
	result = doca_argp_register_param(hairpinq_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register program param: %s", doca_error_get_descr(result));
		return result;
	}

	/* Create and register age thread param */
	result = doca_argp_param_create(&age_thread_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create ARGP param: %s", doca_error_get_descr(result));
		return result;
	}
	doca_argp_param_set_short_name(age_thread_param, "a");
	doca_argp_param_set_long_name(age_thread_param, "age-thread");
	doca_argp_param_set_description(age_thread_param, "Start thread do aging");
	doca_argp_param_set_callback(age_thread_param, age_thread_callback);
	doca_argp_param_set_type(age_thread_param, DOCA_ARGP_TYPE_BOOLEAN);
	result = doca_argp_register_param(age_thread_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register program param: %s", doca_error_get_descr(result));
		return result;
	}

	/* Create and register cluster distance param */
	result = doca_argp_param_create(&cluster_distance_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create ARGP param: %s", doca_error_get_descr(result));
		return result;
	}
	doca_argp_param_set_short_name(cluster_distance_param, "cd");
	doca_argp_param_set_long_name(cluster_distance_param, "cluster-distance");
	doca_argp_param_set_arguments(cluster_distance_param, "<distance>");
	doca_argp_param_set_description(cluster_distance_param, "Set distance threshold used for flow clustering");
	doca_argp_param_set_callback(cluster_distance_param, cluster_distance_callback);
	doca_argp_param_set_type(cluster_distance_param, DOCA_ARGP_TYPE_INT);
	result = doca_argp_register_param(cluster_distance_param);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register program param: %s", doca_error_get_descr(result));
		return result;
	}

	/* Register version callback for DOCA SDK & RUNTIME */
	result = doca_argp_register_version_callback(sdk_version_callback);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register version callback: %s", doca_error_get_descr(result));
		return result;
	}
	return DOCA_SUCCESS;
}

void simple_fwd_map_queue(uint16_t nb_queues)
{
	int i, queue_idx = 0;

	memset(core_params_arr, 0, sizeof(core_params_arr));
	for (i = 0; i < RTE_MAX_LCORE; i++) {
		if (!rte_lcore_is_enabled(i))
			continue;
		core_params_arr[i].ports[0] = 0;
		core_params_arr[i].ports[1] = 1;
		core_params_arr[i].queues[0] = queue_idx;
		core_params_arr[i].queues[1] = queue_idx;
		core_params_arr[i].used = true;
		queue_idx++;
		if (queue_idx >= nb_queues)
			break;
	}
}

void simple_fwd_destroy(struct app_vnf *vnf)
{
	vnf->vnf_destroy();
}
