#include "shared_region.h"
#include <cerrno>
#include <cstdio>
#include <cstring>

namespace {

void report_pthread_error(const char* operation, int error_code) {
    std::fprintf(stderr, "%s: %s\n", operation, std::strerror(error_code));
}


int lock_control_mutex(pthread_mutex_t* mutex) {
    const int rc = pthread_mutex_lock(mutex);
    if (rc == EOWNERDEAD) {
        const int consistent_rc = pthread_mutex_consistent(mutex);
        if (consistent_rc != 0) {
            report_pthread_error("pthread_mutex_consistent", consistent_rc);
            (void)pthread_mutex_unlock(mutex);
            return consistent_rc;
        }
        return 0;
    }
    if (rc != 0) report_pthread_error("pthread_mutex_lock(ctrl_mutex)", rc);
    return rc;
}

bool unlock_control_mutex(pthread_mutex_t* mutex) {
    const int rc = pthread_mutex_unlock(mutex);
    if (rc != 0) {
        report_pthread_error("pthread_mutex_unlock(ctrl_mutex)", rc);
        return false;
    }
    return true;
}

bool recover_after_cond_wait(pthread_mutex_t* mutex, int wait_rc) {
    if (wait_rc == 0) return true;

    if (wait_rc == EOWNERDEAD) {
        const int rc = pthread_mutex_consistent(mutex);
        if (rc == 0) return true;
        report_pthread_error("pthread_mutex_consistent after condition wait", rc);
        return false;
    }

    report_pthread_error("pthread_cond_wait(ctrl_cond)", wait_rc);
    return false;
}

void destroy_initialized_parts(SharedRegion* shm,
                               bool sem_initialized,
                               bool mutex_initialized,
                               bool cond_initialized) {
    if (cond_initialized) (void)pthread_cond_destroy(&shm->ctrl_cond);
    if (mutex_initialized) (void)pthread_mutex_destroy(&shm->ctrl_mutex);
    if (sem_initialized) (void)sem_destroy(&shm->sem);
}

} // namespace

bool shared_region_init(SharedRegion* shm, int num_workers) {
    if (shm == nullptr || num_workers <= 0) {
        std::fprintf(stderr, "shared_region_init: argumentos invalidos\n");
        return false;
    }

    shm->num_workers = num_workers;
    shm->paused = false;
    shm->stop_requested = false;

    bool sem_initialized = false;
    bool mutex_initialized = false;
    pthread_mutexattr_t mutex_attr;
    pthread_condattr_t cond_attr;

    if (sem_init(&shm->sem, 1, 1) < 0) {
        std::perror("sem_init(shared metrics)");
        return false;
    }
    sem_initialized = true;

    int rc = pthread_mutexattr_init(&mutex_attr);
    if (rc != 0) {
        report_pthread_error("pthread_mutexattr_init", rc);
        destroy_initialized_parts(shm, sem_initialized, false, false);
        return false;
    }

    rc = pthread_mutexattr_setpshared(&mutex_attr, PTHREAD_PROCESS_SHARED);
    if (rc != 0) {
        report_pthread_error("pthread_mutexattr_setpshared", rc);
        (void)pthread_mutexattr_destroy(&mutex_attr);
        destroy_initialized_parts(shm, sem_initialized, false, false);
        return false;
    }

    // ROBUST permite recuperar ctrl_mutex si un proceso muere mientras lo tiene
    // bloqueado (por ejemplo, durante una prueba de terminación forzada).
    rc = pthread_mutexattr_setrobust(&mutex_attr, PTHREAD_MUTEX_ROBUST);
    if (rc != 0) {
        report_pthread_error("pthread_mutexattr_setrobust", rc);
        (void)pthread_mutexattr_destroy(&mutex_attr);
        destroy_initialized_parts(shm, sem_initialized, false, false);
        return false;
    }

    rc = pthread_mutex_init(&shm->ctrl_mutex, &mutex_attr);
    (void)pthread_mutexattr_destroy(&mutex_attr);
    if (rc != 0) {
        report_pthread_error("pthread_mutex_init(ctrl_mutex)", rc);
        destroy_initialized_parts(shm, sem_initialized, false, false);
        return false;
    }
    mutex_initialized = true;

    rc = pthread_condattr_init(&cond_attr);
    if (rc != 0) {
        report_pthread_error("pthread_condattr_init", rc);
        destroy_initialized_parts(shm, sem_initialized, mutex_initialized, false);
        return false;
    }

    rc = pthread_condattr_setpshared(&cond_attr, PTHREAD_PROCESS_SHARED);
    if (rc != 0) {
        report_pthread_error("pthread_condattr_setpshared", rc);
        (void)pthread_condattr_destroy(&cond_attr);
        destroy_initialized_parts(shm, sem_initialized, mutex_initialized, false);
        return false;
    }

    rc = pthread_cond_init(&shm->ctrl_cond, &cond_attr);
    (void)pthread_condattr_destroy(&cond_attr);
    if (rc != 0) {
        report_pthread_error("pthread_cond_init(ctrl_cond)", rc);
        destroy_initialized_parts(shm, sem_initialized, mutex_initialized, false);
        return false;
    }

    return true;
}

bool shared_region_destroy(SharedRegion* shm) {
    if (shm == nullptr) return false;

    bool ok = true;
    int rc = pthread_cond_destroy(&shm->ctrl_cond);
    if (rc != 0) {
        report_pthread_error("pthread_cond_destroy(ctrl_cond)", rc);
        ok = false;
    }

    rc = pthread_mutex_destroy(&shm->ctrl_mutex);
    if (rc != 0) {
        report_pthread_error("pthread_mutex_destroy(ctrl_mutex)", rc);
        ok = false;
    }

    if (sem_destroy(&shm->sem) < 0) {
        std::perror("sem_destroy(shared metrics)");
        ok = false;
    }

    return ok;
}

bool shared_wait_if_paused(SharedRegion* shm) {
    // En ejecuciones aisladas como el benchmark, nullptr significa que no hay
    // control compartido y el procesamiento puede continuar normalmente.
    if (shm == nullptr) return true;

    if (lock_control_mutex(&shm->ctrl_mutex) != 0) return false;

    while (shm->paused && !shm->stop_requested) {
        const int rc = pthread_cond_wait(&shm->ctrl_cond, &shm->ctrl_mutex);
        if (!recover_after_cond_wait(&shm->ctrl_mutex, rc)) {
            (void)unlock_control_mutex(&shm->ctrl_mutex);
            return false;
        }
    }

    const bool keep_running = !shm->stop_requested;
    const bool unlock_ok = unlock_control_mutex(&shm->ctrl_mutex);
    return keep_running && unlock_ok;
}

bool shared_stop_requested(SharedRegion* shm) {
    // Sin región compartida no existe una solicitud externa de terminación.
    if (shm == nullptr) return false;

    if (lock_control_mutex(&shm->ctrl_mutex) != 0) return true;
    const bool stop = shm->stop_requested;
    const bool unlock_ok = unlock_control_mutex(&shm->ctrl_mutex);
    return stop || !unlock_ok;
}

bool shared_set_paused(SharedRegion* shm, bool paused) {
    if (shm == nullptr) return false;
    if (lock_control_mutex(&shm->ctrl_mutex) != 0) return false;

    shm->paused = paused;
    const int broadcast_rc = pthread_cond_broadcast(&shm->ctrl_cond);
    const bool unlock_ok = unlock_control_mutex(&shm->ctrl_mutex);

    if (broadcast_rc != 0) {
        report_pthread_error("pthread_cond_broadcast(ctrl_cond)", broadcast_rc);
        return false;
    }
    return unlock_ok;
}

bool shared_toggle_paused(SharedRegion* shm, bool* paused_after) {
    if (shm == nullptr || paused_after == nullptr) return false;
    if (lock_control_mutex(&shm->ctrl_mutex) != 0) return false;

    shm->paused = !shm->paused;
    *paused_after = shm->paused;
    const int broadcast_rc = pthread_cond_broadcast(&shm->ctrl_cond);
    const bool unlock_ok = unlock_control_mutex(&shm->ctrl_mutex);

    if (broadcast_rc != 0) {
        report_pthread_error("pthread_cond_broadcast(ctrl_cond)", broadcast_rc);
        return false;
    }
    return unlock_ok;
}

bool shared_request_stop(SharedRegion* shm) {
    if (shm == nullptr) return false;
    if (lock_control_mutex(&shm->ctrl_mutex) != 0) return false;

    shm->stop_requested = true;
    const int broadcast_rc = pthread_cond_broadcast(&shm->ctrl_cond);
    const bool unlock_ok = unlock_control_mutex(&shm->ctrl_mutex);

    if (broadcast_rc != 0) {
        report_pthread_error("pthread_cond_broadcast(ctrl_cond)", broadcast_rc);
        return false;
    }
    return unlock_ok;
}
