#ifndef SHARED_REGION_H
#define SHARED_REGION_H

#include "common.h"

#include <pthread.h>
#include <semaphore.h>

// Estructura ubicada en memoria compartida POSIX.
// El miembro flexible workers[] ocupa num_workers elementos adicionales al final.
struct SharedRegion {
    sem_t sem;                       
    pthread_mutex_t ctrl_mutex;      
    pthread_cond_t ctrl_cond;        
    bool paused;
    bool stop_requested;
    int num_workers;
    WorkerMetrics workers[];
};

// Inicializa todos los mecanismos de sincronización de la región.
// Debe ejecutarse una sola vez en el coordinador, antes de fork().
bool shared_region_init(SharedRegion* shm, int num_workers);

// Destruye los mecanismos. Solo debe ejecutarse después de terminar y recoger
// todos los procesos trabajadores y cualquier hilo que utilice la región.
bool shared_region_destroy(SharedRegion* shm);

// Bloquea mientras el sistema esté pausado. Devuelve false si se solicitó
// terminación o si ocurre un error de sincronización. Con nullptr devuelve true
// para permitir ejecuciones aisladas sin coordinador (por ejemplo, benchmark).
bool shared_wait_if_paused(SharedRegion* shm);

// Consulta de forma sincronizada la solicitud de terminación.
// Ante un error devuelve true (detener por seguridad). Con nullptr devuelve false.
bool shared_stop_requested(SharedRegion* shm);

// Cambia el estado de pausa y despierta a todos los procesos/hilos que esperan.
bool shared_set_paused(SharedRegion* shm, bool paused);

// Invierte la pausa de forma atómica bajo ctrl_mutex y devuelve el nuevo estado.
bool shared_toggle_paused(SharedRegion* shm, bool* paused_after);

// Solicita terminación y despierta a todos los participantes bloqueados.
bool shared_request_stop(SharedRegion* shm);

#endif // SHARED_REGION_H
