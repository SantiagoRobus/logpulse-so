#include "ui.h"
#include "parser.h"
#include "shared_region.h"

#include <ncurses.h>
#include <sys/inotify.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <poll.h>
#include <cstring>
#include <cstdio>
#include <ctime>
#include <cerrno>
#include <vector>
#include <string>
#include <utility>
#include <fstream>
#include <chrono>

namespace {

std::string get_parent_dir(const std::string& path) {
    const size_t pos = path.find_last_of('/');
    if (pos == std::string::npos) return ".";
    if (pos == 0) return "/";
    return path.substr(0, pos);
}

void drain_fd_lines(int fd, std::string& carry, BoundedBuffer& buffer) {
    char buf[16384];
    for (;;) {
        const ssize_t n = read(fd, buf, sizeof(buf));
        if (n > 0) {
            carry.append(buf, static_cast<size_t>(n));
            size_t start = 0;
            size_t newline = 0;
            while ((newline = carry.find('\n', start)) != std::string::npos) {
                LogItem item;
                item.line = carry.substr(start, newline - start);
                item.is_poison_pill = false;
                buffer.push(std::move(item));
                start = newline + 1;
            }
            if (start > 0) carry.erase(0, start);
            continue;
        }

        if (n < 0 && errno == EINTR) continue;
        // EAGAIN/EWOULDBLOCK es normal: el archivo se abriÃ³ en modo no bloqueante.
        break;
    }
}

void push_remaining_line(std::string& carry, BoundedBuffer& buffer) {
    if (carry.empty()) return;

    LogItem remaining;
    remaining.line = std::move(carry);
    remaining.is_poison_pill = false;
    carry.clear();
    buffer.push(std::move(remaining));
}

// Consume todos los eventos pendientes. Los eventos sirven como notificaciÃ³n;
// la comprobaciÃ³n del inodo se realiza consultando la ruta real del archivo.
bool consume_inotify_events(int inotify_fd) {
    alignas(struct inotify_event) char event_buffer[4096];

    for (;;) {
        const ssize_t n = read(inotify_fd, event_buffer, sizeof(event_buffer));
        if (n > 0) continue;
        if (n == 0) return true;
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) return true;

        perror("read inotify");
        return false;
    }
}

bool wait_for_inotify(int inotify_fd, int timeout_ms) {
    struct pollfd pfd{};
    pfd.fd = inotify_fd;
    pfd.events = POLLIN;

    for (;;) {
        const int ret = poll(&pfd, 1, timeout_ms);
        if (ret < 0 && errno == EINTR) continue;
        if (ret < 0) {
            perror("poll inotify");
            return false;
        }
        if (ret == 0) return true;

        if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) {
            fprintf(stderr, "Error en el descriptor de inotify (revents=%d)\n", pfd.revents);
            return false;
        }
        if (pfd.revents & POLLIN) return consume_inotify_events(inotify_fd);
        return true;
    }
}

} // namespace

bool read_live_inotify(const std::string& filepath,
                       BoundedBuffer& buffer,
                       SharedRegion* shm) {
    if (shm == nullptr) {
        fprintf(stderr, "Error: read_live_inotify requiere SharedRegion vÃ¡lido.\n");
        return false;
    }

    const int inotify_fd = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    if (inotify_fd < 0) {
        perror("inotify_init1");
        return false;
    }

    const std::string parent_dir = get_parent_dir(filepath);
    const int dir_wd = inotify_add_watch(
        inotify_fd,
        parent_dir.c_str(),
        IN_CREATE | IN_MOVED_TO | IN_MOVED_FROM | IN_DELETE | IN_ATTRIB
    );
    if (dir_wd < 0) {
        perror("inotify_add_watch directory");
        close(inotify_fd);
        return false;
    }

    int log_fd = -1;
    int file_wd = -1;
    ino_t current_inode = 0;
    std::string carry;
    bool read_ok = true;

    // Abre la ruta si existe. Si ya hay un descriptor de un inodo anterior,
    // primero drena ese descriptor para no perder registros durante la rotaciÃ³n.
    auto open_target = [&]() -> bool {
        const int new_fd = open(filepath.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
        if (new_fd < 0) return false;

        struct stat new_stat{};
        if (fstat(new_fd, &new_stat) < 0) {
            perror("fstat live log");
            close(new_fd);
            return false;
        }

        if (log_fd >= 0 && new_stat.st_ino == current_inode) {
            close(new_fd);
            return true;
        }

        if (log_fd >= 0) {
            drain_fd_lines(log_fd, carry, buffer);
            push_remaining_line(carry, buffer);
            close(log_fd);
            log_fd = -1;
        }

        if (file_wd >= 0) {
            inotify_rm_watch(inotify_fd, file_wd);
            file_wd = -1;
        }

        log_fd = new_fd;
        current_inode = new_stat.st_ino;
        file_wd = inotify_add_watch(
            inotify_fd,
            filepath.c_str(),
            IN_MODIFY | IN_MOVE_SELF | IN_DELETE_SELF
        );
        if (file_wd < 0) {
            // La vigilancia del directorio sigue permitiendo detectar la recreaciÃ³n
            // del archivo. El descriptor abierto continÃºa siendo vÃ¡lido.
            perror("inotify_add_watch file");
        }
        return true;
    };

    // Espera la creaciÃ³n inicial mediante eventos. El timeout acotado
    // permite comprobar periÃ³dicamente una solicitud de terminaciÃ³n.
    while (log_fd < 0) {
        if (!shared_wait_if_paused(shm)) break;
        if (shared_stop_requested(shm)) break;
        if (open_target()) break;
        if (!wait_for_inotify(inotify_fd, 250)) {
            read_ok = false;
            break;
        }
    }

    if (log_fd >= 0 && read_ok) {
        drain_fd_lines(log_fd, carry, buffer);
    }

    // El descriptor de inotify permanece activo durante el modo en vivo.
    while (read_ok && !shared_stop_requested(shm)) {
        if (!shared_wait_if_paused(shm)) break;
        if (shared_stop_requested(shm)) break;

        if (!wait_for_inotify(inotify_fd, 250)) {
            read_ok = false;
            break;
        }

        // La comprobaciÃ³n por inodo tambiÃ©n cubre eventos agrupados, la pÃ©rdida
        // de eventos de inotify y la ventana entre rename() y la recreaciÃ³n.
        struct stat path_stat{};
        if (stat(filepath.c_str(), &path_stat) == 0 &&
            (log_fd < 0 || path_stat.st_ino != current_inode)) {
            (void)open_target();
        }

        if (log_fd >= 0) {
            drain_fd_lines(log_fd, carry, buffer);
        }
    }

    // Drenar los datos restantes antes de cerrar los descriptores.
    if (log_fd >= 0) {
        drain_fd_lines(log_fd, carry, buffer);
        push_remaining_line(carry, buffer);
        close(log_fd);
    }
    if (file_wd >= 0) inotify_rm_watch(inotify_fd, file_wd);
    inotify_rm_watch(inotify_fd, dir_wd);
    close(inotify_fd);
    return read_ok;
}

int run_batch_read_benchmark(const std::string& filepath,
                             int num_parsers,
                             WorkerMetrics& out_metrics) {
    auto read_fn = [](const std::string& path,
                      BoundedBuffer& buffer,
                      SharedRegion* shm) -> bool {
        const int fd = open(path.c_str(), O_RDONLY);
        if (fd < 0) {
            perror("open benchmark log");
            return false;
        }

        char buf[65536];
        std::string carry;
        bool read_ok = true;

        for (;;) {
            if (shm != nullptr && shared_stop_requested(shm)) break;

            const ssize_t n = read(fd, buf, sizeof(buf));
            if (n > 0) {
                carry.append(buf, static_cast<size_t>(n));
                size_t start = 0;
                size_t newline = 0;
                while ((newline = carry.find('\n', start)) != std::string::npos) {
                    LogItem item;
                    item.line = carry.substr(start, newline - start);
                    item.is_poison_pill = false;
                    buffer.push(std::move(item));
                    start = newline + 1;
                }
                if (start > 0) carry.erase(0, start);
                continue;
            }
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) {
                perror("read benchmark log");
                read_ok = false;
            }
            break;
        }

        if (!carry.empty()) {
            LogItem item;
            item.line = std::move(carry);
            item.is_poison_pill = false;
            buffer.push(std::move(item));
        }
        close(fd);
        return read_ok;
    };

    WorkerConfig cfg;
    cfg.filepath = filepath;
    cfg.mode = RunMode::LIVE;
    cfg.num_parsers = num_parsers;
    return run_worker(cfg, &out_metrics, read_fn);
}

namespace {

const char* state_to_str(WorkerState st) {
    switch (st) {
        case WorkerState::STARTING: return "INICIANDO";
        case WorkerState::RUNNING:  return "ACTIVO";
        case WorkerState::PAUSED:   return "PAUSADO";
        case WorkerState::FINISHED: return "FINALIZADO";
        case WorkerState::ERROR:    return "ERROR";
        case WorkerState::DEAD:     return "MUERTO (SIG)";
        default:                    return "DESCONOCIDO";
    }
}

} // namespace

bool export_metrics_csv(const std::string& csv_path, SharedRegion* shm, int num_workers) {
    if (shm == nullptr || num_workers <= 0) return false;

    const int fd = open(csv_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return false;

    std::vector<WorkerMetrics> snap(static_cast<size_t>(num_workers));
    if (sem_wait(&shm->sem) < 0) {
        close(fd);
        return false;
    }
    for (int i = 0; i < num_workers; ++i) {
        snap[static_cast<size_t>(i)] = shm->workers[i];
    }
    sem_post(&shm->sem);

    std::string out = "archivo,pid,estado,peticiones_totales,mal_formadas,bytes_totales,http_2xx,http_3xx,http_4xx,http_5xx,req_por_seg,tiempo_s,minor_faults,major_faults,vm_rss_kb\n";
    for (int i = 0; i < num_workers; ++i) {
        const auto& w = snap[static_cast<size_t>(i)];
        char row[1024];
        snprintf(row, sizeof(row),
                 "\"%s\",%d,%s,%lu,%lu,%lu,%lu,%lu,%lu,%lu,%.2f,%.4f,%ld,%ld,%ld\n",
                 w.filename, w.pid, state_to_str(w.state),
                 static_cast<unsigned long>(w.total_requests),
                 static_cast<unsigned long>(w.malformed_lines),
                 static_cast<unsigned long>(w.total_bytes),
                 static_cast<unsigned long>(w.status_2xx),
                 static_cast<unsigned long>(w.status_3xx),
                 static_cast<unsigned long>(w.status_4xx),
                 static_cast<unsigned long>(w.status_5xx),
                 w.requests_per_sec, w.elapsed_seconds,
                 w.minor_faults, w.major_faults, w.vm_rss_kb);
        out += row;
    }

    size_t offset = 0;
    while (offset < out.size()) {
        const ssize_t written = write(fd, out.data() + offset, out.size() - offset);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) {
            close(fd);
            return false;
        }
        offset += static_cast<size_t>(written);
    }

    close(fd);
    return true;
}

void run_ncurses_ui(SharedRegion* shm,
                    int num_workers,
                    std::atomic<bool>& global_stop,
                    const std::string& mode_str,
                    int threads_per_worker) {
    if (shm == nullptr || num_workers <= 0) return;

    initscr();
    halfdelay(2); // getch() espera como mÃ¡ximo 200 ms; no se usa nodelay().
    noecho();
    curs_set(0);
    keypad(stdscr, TRUE);

    if (has_colors()) {
        start_color();
        init_pair(1, COLOR_CYAN, COLOR_BLACK);
        init_pair(2, COLOR_GREEN, COLOR_BLACK);
        init_pair(3, COLOR_YELLOW, COLOR_BLACK);
        init_pair(4, COLOR_RED, COLOR_BLACK);
    }

    int selected_worker = 0;
    std::string status_banner =
        "Listo. Controles: [p] Pausar/Reanudar | [e] Exportar CSV | [Tab] Cambiar archivo | [q] Salir";
    std::vector<WorkerMetrics> snap(static_cast<size_t>(num_workers));

    while (!global_stop.load(std::memory_order_relaxed) && !shared_stop_requested(shm)) {
        const int ch = getch();

        if (ch == 'q' || ch == 'Q') {
            global_stop.store(true, std::memory_order_relaxed);
            shared_request_stop(shm);
            break;
        }
        if (ch == 'p' || ch == 'P') {
            bool paused_now = false;
            if (shared_toggle_paused(shm, &paused_now)) {
                status_banner = paused_now
                    ? "PAUSADO. Presione [p] para reanudar."
                    : "REANUDADO. Procesando registros...";
            } else {
                status_banner = "Error al cambiar el estado de pausa.";
            }
        } else if (ch == 'e' || ch == 'E') {
            const std::string csv_file =
                "logpulse_reporte_" + std::to_string(time(nullptr)) + ".csv";
            status_banner = export_metrics_csv(csv_file, shm, num_workers)
                ? "Exportado exitosamente a: " + csv_file
                : "Error al exportar CSV.";
        } else if (ch == '\t' || ch == KEY_RIGHT) {
            selected_worker = (selected_worker + 1) % num_workers;
        } else if (ch == KEY_LEFT) {
            selected_worker = (selected_worker - 1 + num_workers) % num_workers;
        } else if (ch == KEY_RESIZE) {
            resize_term(0, 0);
        }

        if (global_stop.load(std::memory_order_relaxed)) {
            shared_request_stop(shm);
            break;
        }

        if (sem_wait(&shm->sem) == 0) {
            for (int i = 0; i < num_workers; ++i) {
                snap[static_cast<size_t>(i)] = shm->workers[i];
            }
            sem_post(&shm->sem);
        } else if (errno != EINTR) {
            status_banner = "Error al consultar las mÃ©tricas compartidas.";
        }

        erase();
        int max_y = 0;
        int max_x = 0;
        getmaxyx(stdscr, max_y, max_x);
        (void)max_x;

        attron(A_BOLD | COLOR_PAIR(1));
        mvprintw(0, 1, "LOGPULSE - Analizador Concurrente de Logs | Modo: %s | Hilos/Archivo: %d",
                 mode_str.c_str(), threads_per_worker);
        attroff(A_BOLD | COLOR_PAIR(1));

        int row = 2;
        mvprintw(row++, 1, "PROCESOS TRABAJADORES (%d):", num_workers);
        for (int i = 0; i < num_workers && row < max_y - 12; ++i) {
            const auto& w = snap[static_cast<size_t>(i)];
            if (i == selected_worker) attron(A_REVERSE);
            mvprintw(row++, 2, "[%d] PID:%-6d | %-11s | Reqs:%-8lu | ErrFmt:%-5lu | %.1f req/s | %s",
                     i + 1, w.pid, state_to_str(w.state),
                     static_cast<unsigned long>(w.total_requests),
                     static_cast<unsigned long>(w.malformed_lines),
                     w.requests_per_sec, w.filename);
            if (i == selected_worker) attroff(A_REVERSE);
        }

        const auto& cur = snap[static_cast<size_t>(selected_worker)];
        row++;
        if (row < max_y - 8) {
            attron(A_BOLD);
            mvprintw(row++, 1, "DETALLE ARCHIVO [%d]: %s (Tiempo: %.2fs | VmRSS: %ld KB | MinFlt: %ld)",
                     selected_worker + 1, cur.filename, cur.elapsed_seconds,
                     cur.vm_rss_kb, cur.minor_faults);
            attroff(A_BOLD);
            mvprintw(row++, 2, "HTTP 2xx: %-8lu | HTTP 3xx: %-8lu | HTTP 4xx: %-8lu | HTTP 5xx: %-8lu | Bytes: %lu",
                     static_cast<unsigned long>(cur.status_2xx),
                     static_cast<unsigned long>(cur.status_3xx),
                     static_cast<unsigned long>(cur.status_4xx),
                     static_cast<unsigned long>(cur.status_5xx),
                     static_cast<unsigned long>(cur.total_bytes));
            row++;
            mvprintw(row++, 2, "TOP IPs (Top 10)                     | TOP URLs SOLICITADAS (Top 10)         | TOP URLs LENTAS (Prom. s)");
            for (size_t k = 0; k < TOP_N && row < max_y - 2; ++k) {
                mvprintw(row++, 2, "%-20s (%-7lu)     | %-24s (%-7lu) | %-20s (%.3fs)",
                         cur.top_ips[k].count > 0 ? cur.top_ips[k].ip : "-",
                         static_cast<unsigned long>(cur.top_ips[k].count),
                         cur.top_urls[k].count > 0 ? cur.top_urls[k].url : "-",
                         static_cast<unsigned long>(cur.top_urls[k].count),
                         cur.top_slow_urls[k].count > 0 ? cur.top_slow_urls[k].url : "-",
                         cur.top_slow_urls[k].avg_time);
            }
        }

        attron(A_BOLD | COLOR_PAIR(3));
        mvprintw(max_y - 1, 1, "%s", status_banner.c_str());
        attroff(A_BOLD | COLOR_PAIR(3));
        refresh();
    }

    // Ctrl+C/SIGTERM solo modifica global_stop en el manejador. La notificaciÃ³n
    // compartida se ejecuta aquÃ­, en el flujo normal del programa.
    if (global_stop.load(std::memory_order_relaxed) && !shared_stop_requested(shm)) {
        shared_request_stop(shm);
    }
    endwin();
}
