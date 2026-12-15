#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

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

static int connect_to_server(const char *host, const char *port)
{
    struct addrinfo hints;
    struct addrinfo *addresses = NULL;
    struct addrinfo *address;
    int result;
    int connected = -1;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    result = getaddrinfo(host, port, &hints, &addresses);
    if (result != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(result));
        return -1;
    }
    for (address = addresses; address != NULL; address = address->ai_next) {
        int fd = socket(address->ai_family, address->ai_socktype,
                        address->ai_protocol);

        if (fd < 0)
            continue;
        result = connect(fd, address->ai_addr, address->ai_addrlen);
        if (result == 0) {
            connected = fd;
            break;
        }
        close(fd);
    }
    freeaddrinfo(addresses);
    return connected;
}

static int send_message(int fd, const char *message)
{
    size_t length = strlen(message);
    ssize_t sent = send(fd, message, length, 0);

    return sent == (ssize_t)length ? 0 : -1;
}

static void print_line(const char *name, const char *line)
{
    printf("[%s] %s\n", name, line);
    fflush(stdout);
}

static void print_datagram(const char *name, char *message)
{
    char *line = message;
    char *newline;

    while ((newline = strchr(line, '\n')) != NULL) {
        *newline = '\0';
        if (newline > line && newline[-1] == '\r')
            newline[-1] = '\0';
        if (*line != '\0')
            print_line(name, line);
        line = newline + 1;
    }
    if (*line != '\0') {
        size_t length = strlen(line);

        if (length > 0 && line[length - 1] == '\r')
            line[length - 1] = '\0';
        print_line(name, line);
    }
}

static int observe(int fd, const char *name, const char *hello)
{
    char bytes[4096];
    int welcomed = 0;
    int64_t started_ms = monotonic_milliseconds();
    int64_t next_send_ms = 0;

    while (!caught_signal) {
        struct pollfd descriptor = {fd, POLLIN, 0};
        int64_t now = monotonic_milliseconds();
        int timeout = 250;
        int poll_result;

        if (now >= next_send_ms) {
            const char *message = welcomed ? "PING\n" : hello;

            if (send_message(fd, message) != 0) {
                perror("send");
                return -1;
            }
            next_send_ms = now + (welcomed ? 2000 : 1000);
        }
        if (!welcomed && now - started_ms >= 10000) {
            fprintf(stderr, "no UDP welcome received from server\n");
            return -1;
        }
        poll_result = poll(&descriptor, 1, timeout);
        if (poll_result < 0) {
            if (errno == EINTR)
                continue;
            perror("poll");
            return -1;
        }
        if (poll_result == 0)
            continue;
        if (descriptor.revents & POLLIN) {
            ssize_t count = recv(fd, bytes, sizeof(bytes) - 1, 0);
            char *line;

            if (count < 0) {
                if (errno == EINTR || errno == EAGAIN ||
                    errno == EWOULDBLOCK)
                    continue;
                if (errno == ECONNREFUSED && !welcomed)
                    continue;
                perror("recv");
                return -1;
            }
            bytes[count] = '\0';
            line = bytes;
            while (*line == '\n' || *line == '\r')
                ++line;
            if (strncmp(line, "WELCOME ", 8) == 0)
                welcomed = 1;
            print_datagram(name, bytes);
            if (strncmp(line, "EV END ", 7) == 0) {
                (void)send_message(fd, "BYE\n");
                return 0;
            }
            if (strncmp(line, "ERROR ", 6) == 0) {
                fprintf(stderr, "[%s] server rejected observer: %s", name,
                        line + 6);
                return -1;
            }
        }
        if (descriptor.revents & POLLNVAL) {
            fprintf(stderr, "UDP socket became invalid\n");
            return -1;
        }
        if (descriptor.revents & POLLERR) {
            int socket_error = 0;
            socklen_t error_size = sizeof(socket_error);

            if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error,
                           &error_size) != 0) {
                perror("getsockopt");
                return -1;
            }
            if (welcomed && socket_error != 0) {
                errno = socket_error;
                perror("UDP server became unreachable");
                return -1;
            }
        }
    }
    (void)send_message(fd, "BYE\n");
    return 0;
}

static void usage(const char *program)
{
    printf("Usage: %s [--host HOST] [--port PORT] [--name NAME]\n", program);
}

int main(int argc, char **argv)
{
    const char *host = "127.0.0.1";
    const char *port = "5000";
    char default_name[64];
    const char *name;
    char hello[128];
    int fd;
    int result;

    snprintf(default_name, sizeof(default_name), "observer-%ld", (long)getpid());
    name = default_name;
    for (int i = 1; i < argc; ++i) {
        if (strcmp(argv[i], "--help") == 0) {
            usage(argv[0]);
            return 0;
        }
        if (strcmp(argv[i], "--host") == 0 && i + 1 < argc)
            host = argv[++i];
        else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc)
            port = argv[++i];
        else if (strcmp(argv[i], "--name") == 0 && i + 1 < argc)
            name = argv[++i];
        else {
            fprintf(stderr, "unknown or incomplete option: %s\n", argv[i]);
            usage(argv[0]);
            return 2;
        }
    }
    if (strlen(name) == 0 || strlen(name) >= 60 ||
        strpbrk(name, "\r\n") != NULL) {
        fprintf(stderr, "observer name must contain 1 to 59 characters without line breaks\n");
        return 2;
    }
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    fd = connect_to_server(host, port);
    if (fd < 0) {
        fprintf(stderr, "could not connect to %s:%s\n", host, port);
        return 1;
    }
    snprintf(hello, sizeof(hello), "HELLO %s\n", name);
    printf("[%s] sending UDP HELLO to %s:%s as read-only observer\n",
           name, host, port);
    fflush(stdout);
    result = observe(fd, name, hello);
    if (caught_signal)
        printf("[%s] observer disconnected by signal %d\n", name, caught_signal);
    else if (result == 0)
        printf("[%s] observation ended cleanly\n", name);
    else
        fprintf(stderr, "[%s] server connection ended unexpectedly\n", name);
    close(fd);
    return result == 0 ? 0 : 1;
}
