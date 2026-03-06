#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <errno.h>
#include <time.h>

#define _POSIX_C_SOURCE 200809L

// Συνάρτηση για την εκτύπωση της χρήσης
void print_usage(const char *prog_name) {
    fprintf(stderr, "Usage: %s -l <console-logfile> -h <host_IP> -p <host_port>\n", prog_name);
}

// Συνάρτηση για την καταγραφή στο console-logfile
void log_to_file(const char *logfile, const char *message) {
    FILE *file = fopen(logfile, "a");
    if (!file) {
        perror("Failed to open console-logfile");
        return;
    }

    time_t now = time(NULL);
    char timestamp[64];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", localtime(&now));

    fprintf(file, "[%s] %s\n", timestamp, message);
    fclose(file);
}

// Κύρια συνάρτηση
int main(int argc, char *argv[]) {
    char *logfile = NULL;
    char *host_ip = NULL;
    int host_port = 0;

    int opt;
    while ((opt = getopt(argc, argv, "l:h:p:")) != -1) {
        switch (opt) {
            case 'l':
                logfile = strdup(optarg);
                break;
            case 'h':
                host_ip = strdup(optarg);
                break;
            case 'p':
                host_port = atoi(optarg);
                break;
            default:
                print_usage(argv[0]);
                return EXIT_FAILURE;
        }
    }

    if (!logfile || !host_ip || host_port <= 0) {
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    // Δημιουργία socket
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("Failed to create socket");
        return EXIT_FAILURE;
    }

    struct sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(host_port);

    if (inet_pton(AF_INET, host_ip, &server_addr.sin_addr) <= 0) {
        perror("Invalid host IP address");
        close(sock);
        return EXIT_FAILURE;
    }

    // Σύνδεση στον nfs_manager
    if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Failed to connect to nfs_manager");
        close(sock);
        return EXIT_FAILURE;
    }

    printf("Connected to nfs_manager at %s:%d\n", host_ip, host_port);

    char command[1024];
    char response[1024];

    while (1) {
        printf("Enter command (or 'exit' to quit): ");
        if (!fgets(command, sizeof(command), stdin)) {
            break;
        }

        // Αφαίρεση του newline χαρακτήρα
        command[strcspn(command, "\n")] = '\0';

        if (strcmp(command, "exit") == 0) {
            break;
        }

        // Καταγραφή της εντολής στο logfile
        char log_message[2048];
        snprintf(log_message, sizeof(log_message), "Command %s", command);
        log_to_file(logfile, log_message);

        // Αποστολή εντολής στον nfs_manager
        if (send(sock, command, strlen(command), 0) < 0) {
            perror("Failed to send command");
            log_to_file(logfile, "Failed to send command to nfs_manager");
            continue;
        }

        // Λήψη απάντησης από τον nfs_manager
        int bytes_received = recv(sock, response, sizeof(response) - 1, 0);
        if (bytes_received < 0) {
            perror("Failed to receive response");
            log_to_file(logfile, "Failed to receive response from nfs_manager");
            continue;
        }

        response[bytes_received] = '\0';
        printf("Response: %s\n", response);
    
        // Έλεγχος για την εντολή shutdown
        if (strstr(response, "Manager shutdown complete") != NULL) {
            printf("Shutting down nfs_console...\n");
            break;
        }
    }

    close(sock);
    free(logfile);
    free(host_ip);

    return EXIT_SUCCESS;
}