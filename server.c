#define _POSIX_C_SOURCE 200809L

#include "race.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define SERVER_MAX_CLIENTS 128
#define SERVER_LINE_CAPACITY 1024
#define SERVER_CLIENT_TIMEOUT_MS 10000
#define SERVER_SNAPSHOT_INTERVAL_MS 5000

typedef struct {
    int active;
    char name[64];
    struct sockaddr_storage address;
    socklen_t address_length;
    int64_t last_seen_ms;
} Observer;

typedef struct {
    Race race;
    Observer observers[SERVER_MAX_CLIENTS];
    int socket_fd;
    int input_open;
    int autostart;
    int once;
    int stopping;
    unsigned delay_ms;
    int64_t next_round_ms;
    int64_t stop_deadline_ms;
    int64_t next_shutdown_notice_ms;
    int64_t next_snapshot_ms;
} Server;

static volatile sig_atomic_t caught_signal;

static void handle_signal(int signal_number)
{
    caught_signal = signal_number;
}

static int64_t monotonic_milliseconds(void)
{
    struct timespec value;

    if (clock_gettime(CLOCK_MONOTONIC, &value) != 0)
        return 0;
    return (int64_t)value.tv_sec * 1000 + value.tv_nsec / 1000000;
}

static void log_message(const char *format, ...)
{
    va_list args;

    va_start(args, format);
    fputs("[server] ", stdout);
    vprintf(format, args);
    putchar('\n');
    fflush(stdout);
    va_end(args);
}

static void close_observer(Server *server, unsigned index, const char *reason)
{
    Observer *observer = &server->observers[index];

    if (!observer->active)
        return;
    log_message("observer %s disconnected (%s)",
                observer->name, reason);
    memset(observer, 0, sizeof(*observer));
}

static int send_to_observer(Server *server, unsigned index,
                            const char *message)
{
    Observer *observer = &server->observers[index];
    size_t length = strlen(message);
    ssize_t sent;

    if (!observer->active)
        return -1;
    sent = sendto(server->socket_fd, message, length, 0,
                  (struct sockaddr *)&observer->address,
                  observer->address_length);
    if (sent < 0) {
        log_message("could not send UDP datagram to observer %s: %s",
                    observer->name, strerror(errno));
        return -1;
    }
    if ((size_t)sent != length) {
        log_message("incomplete UDP datagram sent to observer %s",
                    observer->name);
        return -1;
    }
    return 0;
}

static void send_formatted(Server *server, unsigned index,
                           const char *format, ...)
{
    char message[SERVER_LINE_CAPACITY * 2];
    va_list args;
    int length;

    va_start(args, format);
    length = vsnprintf(message, sizeof(message), format, args);
    va_end(args);
    if (length < 0 || (size_t)length >= sizeof(message)) {
        log_message("observer message exceeds UDP datagram buffer");
        return;
    }
    send_to_observer(server, index, message);
}

static void broadcast_event(void *context, const char *event)
{
    Server *server = context;
    char message[SERVER_LINE_CAPACITY * 2];
    int length;

    log_message("%s", event);
    length = snprintf(message, sizeof(message), "EV %s\n", event);
    if (length < 0 || (size_t)length >= sizeof(message)) {
        log_message("event exceeds UDP datagram buffer");
        return;
    }
    for (unsigned i = 0; i < SERVER_MAX_CLIENTS; ++i) {
        if (server->observers[i].active)
            send_to_observer(server, i, message);
    }
}

static void send_snapshot(Server *server, unsigned index)
{
    const char *state = server->race.state == RACE_WAITING ? "waiting" :
        server->race.state == RACE_RUNNING ? "running" : "finished";

    send_formatted(server, index,
                   "EV SNAPSHOT state=%s round=%u lanes=%u cells=%u laps=%u "
                   "teams=%u cars=%u\n",
                   state, server->race.rounds, server->race.config.lanes,
                   server->race.config.cells, server->race.config.laps,
                   server->race.config.teams, server->race.car_count);
    for (unsigned i = 0; i < server->race.car_count; ++i) {
        const RaceCar *car = &server->race.cars[i];
        const char *status = car->finished ? "FINISH" :
            car->retired ? "RETIRED" : "RUNNING";

        send_formatted(server, index,
                       "EV CAR id=%u team=%u vehicle=%u status=%s "
                       "progress=%lld lane=%u cell=%u points=%llu rank=%u\n",
                       car->id, car->team, car->vehicle, status,
                       (long long)car->progress, car->lane,
                       race_cell(&server->race, car->progress),
                       (unsigned long long)car->points,
                       car->final_rank);
    }
    if (race_is_done(&server->race))
        send_formatted(server, index,
                       "EV END status=complete rounds=%u\n",
                       server->race.rounds);
}

static int set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);

    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        return -1;
    return 0;
}

static int create_udp_socket(const char *host, const char *port)
{
    struct addrinfo hints;
    struct addrinfo *addresses = NULL;
    struct addrinfo *address;
    int socket_fd = -1;
    int result;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    hints.ai_flags = AI_PASSIVE;
    result = getaddrinfo(host, port, &hints, &addresses);
    if (result != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(result));
        return -1;
    }
    for (address = addresses; address != NULL; address = address->ai_next) {
        int reuse = 1;

        socket_fd = socket(address->ai_family, address->ai_socktype,
                           address->ai_protocol);
        if (socket_fd < 0)
            continue;
        setsockopt(socket_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        if (set_nonblocking(socket_fd) == 0 &&
            bind(socket_fd, address->ai_addr, address->ai_addrlen) == 0)
            break;
        close(socket_fd);
        socket_fd = -1;
    }
    freeaddrinfo(addresses);
    if (socket_fd < 0)
        perror("UDP bind");
    return socket_fd;
}

static int same_address(const Observer *observer,
                        const struct sockaddr_storage *address,
                        socklen_t address_length)
{
    (void)address_length;
    if (!observer->active ||
        observer->address.ss_family != address->ss_family)
        return 0;
    if (address->ss_family == AF_INET) {
        const struct sockaddr_in *left =
            (const struct sockaddr_in *)&observer->address;
        const struct sockaddr_in *right =
            (const struct sockaddr_in *)address;

        return left->sin_port == right->sin_port &&
            left->sin_addr.s_addr == right->sin_addr.s_addr;
    }
    if (address->ss_family == AF_INET6) {
        const struct sockaddr_in6 *left =
            (const struct sockaddr_in6 *)&observer->address;
        const struct sockaddr_in6 *right =
            (const struct sockaddr_in6 *)address;

        return left->sin6_port == right->sin6_port &&
            left->sin6_scope_id == right->sin6_scope_id &&
            memcmp(&left->sin6_addr, &right->sin6_addr,
                   sizeof(left->sin6_addr)) == 0;
    }
    return 0;
}

static void send_observer_snapshot(Server *server, unsigned index)
{
    send_formatted(server, index, "WELCOME role=observer name=%s\n",
                   server->observers[index].name);
    send_snapshot(server, index);
}

static void send_to_address(Server *server,
                            const struct sockaddr_storage *address,
                            socklen_t address_length, const char *message)
{
    size_t length = strlen(message);
    ssize_t sent = sendto(server->socket_fd, message, length, 0,
                          (const struct sockaddr *)address, address_length);

    if (sent < 0) {
        log_message("could not reply to UDP client: %s", strerror(errno));
    } else if ((size_t)sent != length) {
        log_message("incomplete UDP reply sent");
    }
}

static void process_observer_datagram(Server *server, char *message,
                                      struct sockaddr_storage *address,
                                      socklen_t address_length)
{
    size_t length = strlen(message);
    unsigned slot;
    char *name;
    int was_active;
    int same_endpoint;

    while (length > 0 &&
           (message[length - 1] == '\n' || message[length - 1] == '\r'))
        message[--length] = '\0';
    if (strncmp(message, "HELLO ", 6) == 0) {
        name = message + 6;
        while (*name == ' ')
            ++name;
        length = strlen(name);
        if (length == 0 || length >= sizeof(server->observers[0].name)) {
            send_to_address(server, address, address_length,
                            "ERROR invalid observer name\n");
            return;
        }
        for (size_t i = 0; i < length; ++i) {
            unsigned char character = (unsigned char)name[i];

            if (!isalnum(character) && character != '-' &&
                character != '_' && character != '.')
                name[i] = '_';
        }
        for (slot = 0; slot < SERVER_MAX_CLIENTS; ++slot) {
            if (same_address(&server->observers[slot], address,
                             address_length) ||
                (server->observers[slot].active &&
                 strcmp(server->observers[slot].name, name) == 0))
                break;
        }
        if (slot == SERVER_MAX_CLIENTS) {
            for (slot = 0; slot < SERVER_MAX_CLIENTS; ++slot) {
                if (!server->observers[slot].active)
                    break;
            }
        }
        if (slot == SERVER_MAX_CLIENTS) {
            send_to_address(server, address, address_length,
                            "ERROR observer limit reached\n");
            log_message("UDP observer rejected: observer limit reached");
            return;
        }
        was_active = server->observers[slot].active;
        same_endpoint = was_active &&
            same_address(&server->observers[slot], address, address_length);
        if (!was_active)
            log_message("UDP observer %s connected", name);
        else if (!same_endpoint)
            log_message("UDP observer %s reconnected from a new endpoint",
                        server->observers[slot].name);
        server->observers[slot].active = 1;
        memcpy(server->observers[slot].name, name, strlen(name) + 1);
        memcpy(&server->observers[slot].address, address,
               address_length);
        server->observers[slot].address_length = address_length;
        server->observers[slot].last_seen_ms = monotonic_milliseconds();
        send_observer_snapshot(server, slot);
    } else {
        for (slot = 0; slot < SERVER_MAX_CLIENTS; ++slot) {
            if (same_address(&server->observers[slot], address,
                             address_length))
                break;
        }
        if (slot == SERVER_MAX_CLIENTS) {
            send_to_address(server, address, address_length,
                            "ERROR send HELLO name first\n");
            return;
        }
        if (strcmp(message, "PING") == 0) {
            server->observers[slot].last_seen_ms = monotonic_milliseconds();
        } else if (strcmp(message, "BYE") == 0) {
            close_observer(server, slot, "client sent BYE");
        } else {
            send_to_observer(server, slot,
                             "EV ERROR read-only observer\n");
        }
    }
}

static void read_observers(Server *server)
{
    for (;;) {
        char message[SERVER_LINE_CAPACITY];
        struct sockaddr_storage address;
        socklen_t address_length = sizeof(address);
        ssize_t count = recvfrom(server->socket_fd, message,
                                 sizeof(message) - 1, 0,
                                 (struct sockaddr *)&address,
                                 &address_length);

        if (count < 0) {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                return;
            log_message("recvfrom failed: %s", strerror(errno));
            return;
        }
        message[count] = '\0';
        process_observer_datagram(server, message, &address, address_length);
    }
}

static void begin_shutdown(Server *server, const char *reason)
{
    if (server->stopping)
        return;
    server->stopping = 1;
    log_message("shutdown requested: %s", reason);
    broadcast_event(server, "END status=server-shutdown");
    server->stop_deadline_ms = monotonic_milliseconds() + 800;
    server->next_shutdown_notice_ms = monotonic_milliseconds() + 200;
}

static void process_command(Server *server, char *line)
{
    size_t length = strlen(line);

    while (length > 0 && isspace((unsigned char)line[length - 1]))
        line[--length] = '\0';
    while (*line != '\0' && isspace((unsigned char)*line))
        ++line;

    if (strcmp(line, "start") == 0) {
        if (server->race.state == RACE_WAITING) {
            race_start(&server->race);
            server->next_round_ms = monotonic_milliseconds();
        } else {
            log_message("start ignored: race is already active or complete");
        }
    } else if (strcmp(line, "status") == 0) {
        log_message("state=%s round=%u active-UDP-observers:",
                    server->race.state == RACE_WAITING ? "waiting" :
                    server->race.state == RACE_RUNNING ? "running" : "finished",
                    server->race.rounds);
        for (unsigned i = 0; i < SERVER_MAX_CLIENTS; ++i) {
            if (server->observers[i].active)
                log_message("  %s", server->observers[i].name);
        }
    } else if (strcmp(line, "quit") == 0) {
        begin_shutdown(server, "operator command");
    } else if (line[0] != '\0') {
        log_message("unknown command; use start, status or quit");
    }
}

static void read_server_commands(Server *server, char *line, size_t *line_length)
{
    char bytes[256];
    ssize_t count = read(STDIN_FILENO, bytes, sizeof(bytes));

    if (count == 0) {
        server->input_open = 0;
        return;
    }
    if (count < 0) {
        if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
            perror("stdin");
            server->input_open = 0;
        }
        return;
    }
    for (ssize_t i = 0; i < count; ++i) {
        if (bytes[i] == '\n') {
            line[*line_length] = '\0';
            process_command(server, line);
            *line_length = 0;
        } else if (*line_length + 1 < 255) {
            line[(*line_length)++] = bytes[i];
        }
    }
}

static int server_loop(Server *server)
{
    char command_line[256];
    size_t command_length = 0;

    if (server->autostart) {
        race_start(&server->race);
        server->next_round_ms = monotonic_milliseconds();
    } else {
        log_message("ready; connect observers, then enter start");
    }
    while (1) {
        struct pollfd descriptors[2];
        nfds_t count = 0;
        int timeout = -1;
        int poll_result;
        int64_t now = monotonic_milliseconds();

        if (caught_signal && !server->stopping)
            begin_shutdown(server, caught_signal == SIGINT ? "SIGINT" : "SIGTERM");
        if (server->stopping && now >= server->stop_deadline_ms)
            break;

        if (server->socket_fd >= 0) {
            descriptors[count].fd = server->socket_fd;
            descriptors[count].events = POLLIN;
            descriptors[count].revents = 0;
            ++count;
        }
        if (server->input_open && !server->stopping) {
            descriptors[count].fd = STDIN_FILENO;
            descriptors[count].events = POLLIN;
            descriptors[count].revents = 0;
            ++count;
        }

        if (server->stopping) {
            int64_t remaining = server->stop_deadline_ms - now;

            timeout = remaining < 100 ? (int)remaining : 100;
        } else if (server->race.state == RACE_RUNNING) {
            int64_t remaining = server->next_round_ms - now;

            timeout = remaining <= 0 ? 0 :
                remaining > 1000 ? 1000 : (int)remaining;
        } else {
            timeout = count == 0 ? -1 : 1000;
        }
        poll_result = poll(descriptors, count, timeout);
        if (poll_result < 0 && errno != EINTR) {
            perror("poll");
            return -1;
        }
        if (poll_result > 0) {
            for (nfds_t i = 0; i < count; ++i) {
                if (descriptors[i].revents == 0)
                    continue;
                if (descriptors[i].fd == server->socket_fd) {
                    if (descriptors[i].revents & POLLIN)
                        read_observers(server);
                    if (descriptors[i].revents &
                        (POLLERR | POLLHUP | POLLNVAL))
                        log_message("UDP socket reported an error");
                } else {
                    if (descriptors[i].revents & (POLLIN | POLLHUP))
                        read_server_commands(server, command_line,
                                             &command_length);
                }
            }
        }
        now = monotonic_milliseconds();
        if (server->stopping && now >= server->next_shutdown_notice_ms &&
            now < server->stop_deadline_ms) {
            for (unsigned i = 0; i < SERVER_MAX_CLIENTS; ++i) {
                if (server->observers[i].active)
                    send_to_observer(server, i,
                                     "EV END status=server-shutdown\n");
            }
            server->next_shutdown_notice_ms = now + 200;
        }
        if (!server->stopping && now >= server->next_snapshot_ms) {
            for (unsigned i = 0; i < SERVER_MAX_CLIENTS; ++i) {
                if (server->observers[i].active)
                    send_snapshot(server, i);
            }
            server->next_snapshot_ms = now + SERVER_SNAPSHOT_INTERVAL_MS;
        }
        for (unsigned i = 0; i < SERVER_MAX_CLIENTS; ++i) {
            Observer *observer = &server->observers[i];

            if (observer->active &&
                now - observer->last_seen_ms > SERVER_CLIENT_TIMEOUT_MS)
                close_observer(server, i, "heartbeat timeout");
        }
        if (!server->stopping && server->race.state == RACE_RUNNING &&
            now >= server->next_round_ms) {
            race_run_round(&server->race);
            if (race_is_done(&server->race)) {
                broadcast_event(server, "END status=complete");
                if (server->once)
                    begin_shutdown(server, "race complete (--once)");
            } else {
                server->next_round_ms = now + server->delay_ms;
            }
        }
    }
    return 0;
}

static char *trim(char *text)
{
    char *end;

    while (isspace((unsigned char)*text))
        ++text;
    end = text + strlen(text);
    while (end > text && isspace((unsigned char)end[-1]))
        *--end = '\0';
    return text;
}

static int parse_uint64(const char *text, uint64_t *value)
{
    char *end;
    unsigned long long parsed;

    while (isspace((unsigned char)*text))
        ++text;
    if (*text == '-' || *text == '\0')
        return -1;
    errno = 0;
    parsed = strtoull(text, &end, 10);
    if (errno != 0 || end == text || *trim(end) != '\0')
        return -1;
    *value = (uint64_t)parsed;
    return 0;
}

static int set_config_value(RaceConfig *config, const char *key,
                            const char *value)
{
    uint64_t number;

    if (strcmp(key, "classification") == 0) {
        if (strcmp(value, "finish") == 0)
            config->points_classification = 0;
        else if (strcmp(value, "points") == 0)
            config->points_classification = 1;
        else
            return -1;
        return 0;
    }
    if (parse_uint64(value, &number) != 0)
        return -1;
    if (strcmp(key, "seed") == 0) {
        config->seed = number;
        return 0;
    }
    if (number > UINT32_MAX)
        return -1;
    if (strcmp(key, "lanes") == 0)
        config->lanes = (unsigned)number;
    else if (strcmp(key, "cells") == 0)
        config->cells = (unsigned)number;
    else if (strcmp(key, "laps") == 0)
        config->laps = (unsigned)number;
    else if (strcmp(key, "teams") == 0)
        config->teams = (unsigned)number;
    else if (strcmp(key, "bonus_points") == 0)
        config->bonus_points = (unsigned)number;
    else if (strcmp(key, "retire_gap") == 0)
        config->retire_gap = (unsigned)number;
    else if (strcmp(key, "max_rounds") == 0)
        config->max_rounds = (unsigned)number;
    else
        return -1;
    return 0;
}

static int load_config(const char *path, RaceConfig *config)
{
    FILE *file = fopen(path, "r");
    char line[256];
    unsigned line_number = 0;

    if (file == NULL) {
        perror(path);
        return -1;
    }
    while (fgets(line, sizeof(line), file) != NULL) {
        char *entry;
        char *equal;
        ++line_number;
        entry = trim(line);
        if (*entry == '\0' || *entry == '#')
            continue;
        equal = strchr(entry, '=');
        if (equal == NULL) {
            fprintf(stderr, "%s:%u: expected key=value\n", path, line_number);
            fclose(file);
            return -1;
        }
        *equal = '\0';
        if (set_config_value(config, trim(entry), trim(equal + 1)) != 0) {
            fprintf(stderr, "%s:%u: invalid configuration entry\n",
                    path, line_number);
            fclose(file);
            return -1;
        }
    }
    if (ferror(file)) {
        perror(path);
        fclose(file);
        return -1;
    }
    fclose(file);
    return 0;
}

static void print_usage(const char *program)
{
    printf("Usage: %s [--bind IPv4|IPv6|host] [--port PORT] [options]\n"
           "Options: --config FILE --seed N --delay-ms N --retire-gap N\n"
           "         --max-rounds N --autostart --once --help\n"
           "Commands while running: start, status, quit\n", program);
}

static int parse_option_number(const char *option, const char *text,
                               uint64_t *value)
{
    if (parse_uint64(text, value) != 0) {
        fprintf(stderr, "%s expects a non-negative integer\n", option);
        return -1;
    }
    return 0;
}

int main(int argc, char **argv)
{
    RaceConfig config;
    static Server server;
    const char *bind_host = "0.0.0.0";
    const char *port = "5000";
    const char *config_path = NULL;
    char error[256];

    race_config_defaults(&config);
    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--help") == 0) {
            print_usage(argv[0]);
            return 0;
        }
        if (strcmp(argv[i], "--config") == 0 && i + 1 < argc)
            config_path = argv[i + 1];
    }
    if (config_path != NULL && load_config(config_path, &config) != 0)
        return 2;

    memset(&server, 0, sizeof(server));
    server.socket_fd = -1;
    server.input_open = 1;
    server.delay_ms = 100;

    for (int i = 1; i < argc; ++i) {
        uint64_t number;

        if (strcmp(argv[i], "--config") == 0) {
            ++i;
        } else if (strcmp(argv[i], "--bind") == 0 && i + 1 < argc) {
            bind_host = argv[++i];
        } else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
            port = argv[++i];
        } else if (strcmp(argv[i], "--seed") == 0 && i + 1 < argc) {
            if (parse_option_number("--seed", argv[++i], &config.seed) != 0)
                return 2;
        } else if (strcmp(argv[i], "--delay-ms") == 0 && i + 1 < argc) {
            if (parse_option_number("--delay-ms", argv[++i], &number) != 0 ||
                number > 60000) {
                fprintf(stderr, "--delay-ms must be between 0 and 60000\n");
                return 2;
            }
            server.delay_ms = (unsigned)number;
        } else if (strcmp(argv[i], "--retire-gap") == 0 && i + 1 < argc) {
            if (parse_option_number("--retire-gap", argv[++i], &number) != 0 ||
                number > UINT32_MAX)
                return 2;
            config.retire_gap = (unsigned)number;
        } else if (strcmp(argv[i], "--max-rounds") == 0 && i + 1 < argc) {
            if (parse_option_number("--max-rounds", argv[++i], &number) != 0 ||
                number > UINT32_MAX)
                return 2;
            config.max_rounds = (unsigned)number;
        } else if (strcmp(argv[i], "--autostart") == 0) {
            server.autostart = 1;
        } else if (strcmp(argv[i], "--once") == 0) {
            server.once = 1;
        } else {
            fprintf(stderr, "unknown or incomplete option: %s\n", argv[i]);
            print_usage(argv[0]);
            return 2;
        }
    }
    if (race_config_validate(&config, error, sizeof(error)) != 0) {
        fprintf(stderr, "configuration error: %s\n", error);
        return 2;
    }
    if (race_init(&server.race, &config, broadcast_event, &server,
                  error, sizeof(error)) != 0) {
        fprintf(stderr, "race initialization failed: %s\n", error);
        return 2;
    }
    server.socket_fd = create_udp_socket(bind_host, port);
    if (server.socket_fd < 0)
        return 1;
    server.next_snapshot_ms =
        monotonic_milliseconds() + SERVER_SNAPSHOT_INTERVAL_MS;
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    log_message("listening on %s:%s; UDP observers are read-only",
                bind_host, port);
    log_message("track lanes=%u cells=%u laps=%u teams=%u seed=%llu",
                config.lanes, config.cells, config.laps, config.teams,
                (unsigned long long)config.seed);
    log_message("commands: start, status, quit");

    if (server_loop(&server) != 0) {
        for (unsigned i = 0; i < SERVER_MAX_CLIENTS; ++i)
            close_observer(&server, i, "server failure");
        if (server.socket_fd >= 0)
            close(server.socket_fd);
        return 1;
    }
    for (unsigned i = 0; i < SERVER_MAX_CLIENTS; ++i)
        close_observer(&server, i, "server stopped");
    if (server.socket_fd >= 0)
        close(server.socket_fd);
    log_message("server stopped");
    return 0;
}
