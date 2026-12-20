
/*
 * Odyssey.
 *
 * Scalable PostgreSQL connection pooler.
 */

#include <odyssey.h>

#include <kiwi/kiwi.h>
#include <machinarium/machinarium.h>

#include <rwr.h>
#include <backend.h>
#include <global.h>
#include <io.h>
#include <instance.h>
#include <server.h>
#include <storage.h>
#include <rules.h>
#include <util.h>
#include <wait_event.h>

static od_retcode_t od_rwr_parse_text_datarow(machine_msg_t *msg, char *buf,
					      size_t buf_size)
{
	char *pos = (char *)machine_msg_data(msg) + 1;
	uint32_t pos_size = machine_msg_size(msg) - 1;

	/* size */
	uint32_t size;
	int rc;
	rc = kiwi_read32(&size, &pos, &pos_size);
	if (kiwi_unlikely(rc == -1)) {
		goto error;
	}

	/* count */
	uint16_t count;
	rc = kiwi_read16(&count, &pos, &pos_size);
	if (kiwi_unlikely(rc == -1)) {
		goto error;
	}

	/* we expect exactly one column */
	if (count != 1) {
		goto error;
	}

	uint32_t len;
	rc = kiwi_read32(&len, &pos, &pos_size);
	if (kiwi_unlikely(rc == -1)) {
		goto error;
	}

	/* SQL NULL is encoded as length = -1 (0xFFFFFFFF in uint32_t) */
	if (len == (uint32_t)-1) {
		goto error;
	}

	/* the declared column length must fit the rest of the message */
	if (len > pos_size) {
		goto error;
	}

	if (len + 1 > buf_size) {
		goto error;
	}

	memcpy(buf, pos, len);
	buf[len] = '\0';

	return OK_RESPONSE;
error:
	return NOT_OK_RESPONSE;
}

static od_retcode_t od_rwr_lsn_is_valid(const char *lsn)
{
	/* pg_lsn format: [0-9A-F]{1,8}/[0-9A-F]{1,8}, e.g. 0/302CD20 */
	int slashes = 0;
	const char *p;
	for (p = lsn; *p != '\0'; ++p) {
		if (*p == '/') {
			slashes++;
			continue;
		}
		if (!isxdigit((unsigned char)*p)) {
			return NOT_OK_RESPONSE;
		}
	}
	if (slashes != 1) {
		return NOT_OK_RESPONSE;
	}
	if (lsn[0] == '\0' || lsn[0] == '/' || p[-1] == '/') {
		return NOT_OK_RESPONSE;
	}
	return OK_RESPONSE;
}

/*
 * Rule overrides the global timeout, including an explicit 0 (no limit).
 */
uint32_t od_rwr_timeout_ms(od_client_t *client)
{
	od_instance_t *instance = client->global->instance;
	uint64_t timeout_ms = instance->config.rwr_wait_timeout_ms;
	if (client->rule->rwr_wait_timeout_ms >= 0) {
		timeout_ms = client->rule->rwr_wait_timeout_ms;
	}
	return timeout_ms == 0 ? UINT32_MAX : (uint32_t)timeout_ms;
}

static void od_rwr_capture_lsn_result(od_client_t *client, machine_msg_t *msg)
{
	od_instance_t *instance = client->global->instance;
	char lsn[OD_RWR_LSN_MAX];
	if (od_rwr_parse_text_datarow(msg, lsn, sizeof(lsn)) != OK_RESPONSE ||
	    od_rwr_lsn_is_valid(lsn) != OK_RESPONSE) {
		od_error(&instance->logger, client, client->server,
			 "can't parse pg_current_wal_insert_lsn result");
		client->rwr_last_lsn_valid = false;
		return;
	}

	od_snprintf(client->rwr_last_lsn, sizeof(client->rwr_last_lsn), "%s",
		    lsn);
	client->rwr_last_lsn_valid = true;
	od_debug(&instance->logger, client, client->server,
		 "read-your-writes: captured lsn %s", lsn);
}

static od_frontend_status_t od_rwr_run_query(od_client_t *client,
					     const char *query, int capture,
					     uint32_t write_timeout_ms,
					     od_wait_event_t write_event,
					     od_wait_event_t read_event)
{
	od_server_t *server = client->server;
	size_t query_len = strlen(query) + 1;
	kiwi_header_t header = { .type = KIWI_FE_QUERY };
	kiwi_header_set_size(&header, sizeof(header) + query_len);
	struct iovec iov[] = {
		{ .iov_base = &header, .iov_len = sizeof(header) },
		{ .iov_base = (void *)query, .iov_len = query_len },
	};
	int rc = od_io_writev(&server->io, iov, 2, write_timeout_ms, 0,
			      write_event);
	if (rc != 0) {
		return OD_ESERVER_WRITE;
	}
	od_server_sync_request(server, 1);

	uint32_t timeout_ms = od_rwr_timeout_ms(client);
	uint64_t deadline = machine_time_ms() + timeout_ms;
	int failed = 0;
	int rows = 0;
	for (;;) {
		uint32_t remaining_ms = UINT32_MAX;
		if (timeout_ms != UINT32_MAX) {
			uint64_t now = machine_time_ms();
			remaining_ms = now < deadline ? deadline - now : 0;
		}
		od_wait_event_start(read_event);
		machine_msg_t *msg =
			od_read(&server->io, remaining_ms, OD_READ_BE);
		od_wait_event_end(read_event);
		if (msg == NULL) {
			od_gerror(client, server,
				  "read-your-writes: internal query failed: %s",
				  machine_timedout(server->io.io) ?
					  "timed out" :
					  od_io_error(&server->io));
			return OD_ESERVER_READ;
		}

		char *data = machine_msg_data(msg);
		int size = machine_msg_size(msg);
		kiwi_be_type_t type = *(uint8_t *)data;
		od_frontend_status_t status = OD_OK;
		switch (type) {
		case KIWI_BE_DATA_ROW:
			if (++rows > 1) {
				status = OD_ESERVER_READ;
			} else if (capture) {
				od_rwr_capture_lsn_result(client, msg);
			}
			break;
		case KIWI_BE_ERROR_RESPONSE:
			od_backend_error(server, data, size);
			failed = 1;
			break;
		case KIWI_BE_PARAMETER_STATUS:
			if (od_backend_update_parameter(server, data, size,
							1) != 0) {
				status = OD_ESERVER_READ;
			}
			break;
		case KIWI_BE_READY_FOR_QUERY:
			if (od_backend_ready(server, data, size) != 0) {
				status = OD_ESERVER_READ;
			}
			if (capture && (failed || rows != 1)) {
				client->rwr_last_lsn_valid = false;
			}
			break;
		case KIWI_BE_ROW_DESCRIPTION:
		case KIWI_BE_COMMAND_COMPLETE:
		case KIWI_BE_NOTICE_RESPONSE:
		case KIWI_BE_NOTIFICATION_RESPONSE:
			break;
		default:
			status = OD_ESERVER_READ;
			break;
		}
		machine_msg_free(msg);
		if (status != OD_OK || type == KIWI_BE_READY_FOR_QUERY) {
			return status;
		}
	}
}

od_retcode_t od_rwr_capture_lsn(od_client_t *client, od_server_t *server)
{
	if (client == NULL || !client->rwr_consistent ||
	    server->is_transaction || server->endpoint == NULL ||
	    server->in_hot_standby == 1) {
		return OK_RESPONSE;
	}

	const char *query =
		server->in_hot_standby < 0 ?
			"SELECT pg_current_wal_insert_lsn() WHERE NOT pg_is_in_recovery()" :
			"SELECT pg_current_wal_insert_lsn()";
	if (od_rwr_run_query(client, query, 1, od_rwr_timeout_ms(client),
			     OD_WAIT_RESET_SERVER_WRITE,
			     OD_WAIT_RESET_SERVER_READ) != OD_OK) {
		client->rwr_last_lsn_valid = false;
		return NOT_OK_RESPONSE;
	}
	return OK_RESPONSE;
}

od_frontend_status_t od_rwr_wait(od_client_t *client, uint32_t timeout_ms)
{
	od_server_t *server = client->server;
	if (server == NULL) {
		return OD_ATTACH;
	}
	if (!server->rwr_wait_pending) {
		return OD_OK;
	}
	server->rwr_wait_pending = false;

	if (!client->rwr_consistent || !client->rwr_last_lsn_valid ||
	    server->is_transaction || server->in_hot_standby != 1 ||
	    server->endpoint == NULL) {
		return OD_OK;
	}

	od_storage_endpoint_t *endpoint = server->endpoint;
	int version = od_storage_endpoint_server_version(endpoint);
	if (version < 19) {
		return OD_OK;
	}

	if (od_rwr_lsn_is_valid(client->rwr_last_lsn) != OK_RESPONSE) {
		return OD_OK;
	}

	char query[OD_RWR_LSN_MAX + sizeof("WAIT FOR LSN ''")];
	od_snprintf(query, sizeof(query), "WAIT FOR LSN '%s'",
		    client->rwr_last_lsn);
	return od_rwr_run_query(client, query, 0,
				od_min(timeout_ms, od_rwr_timeout_ms(client)),
				OD_WAIT_QUERY_SERVER_WRITE,
				OD_WAIT_QUERY_SERVER_READ);
}
