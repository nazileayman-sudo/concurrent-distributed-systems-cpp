// -----------------------------------------------------------------------------
// Sistemas Concurrentes y Distribuidos
// Monitor SU - 4 trabajadores, 100 maderas, versión sin bloqueo
// -----------------------------------------------------------------------------

#include <iostream>
#include <thread>
#include <random>
#include <chrono>
#include "scd.h"

using namespace std;
using namespace scd;

constexpr int NUM_TRABAJADORES = 4;
constexpr int MAX_MADERAS = 100;
constexpr int NUM_ACCIONES = 50;  // cuántas acciones hace cada trabajador
constexpr int MIN_MS = 10, MAX_MS = 60;

mutex mtx;

// -----------------------------------------------------------------------------
// Monitor que controla el montón de madera

class MontonMadera : public HoareMonitor
{
private:
    int num_maderas;
    CondVar puede_talar, puede_destruir;

public:
    MontonMadera();
    bool talar();     // devuelve true si taló, false si no pudo
    bool destruir();  // idem
    int consultar() { return num_maderas; }
};

// -----------------------------------------------------------------------------

MontonMadera::MontonMadera()
{
    num_maderas = 100;
    puede_talar = newCondVar();
    puede_destruir = newCondVar();
}

// -----------------------------------------------------------------------------

bool MontonMadera::talar()
{
    if (num_maderas == MAX_MADERAS)
        return false; // no puede talar, ya está lleno

    num_maderas++;
    mtx.lock();
    cout << "🪓  Talar -> ahora hay " << num_maderas << " maderas." << endl;
    mtx.unlock();

    puede_destruir.signal();
    return true;
}

// -----------------------------------------------------------------------------

bool MontonMadera::destruir()
{
    if (num_maderas == 0)
        return false; // no puede destruir, no hay madera

    num_maderas--;
    mtx.lock();
    cout << "🔥  Destruir -> ahora hay " << num_maderas << " maderas." << endl;
    mtx.unlock();

    puede_talar.signal();
    return true;
}

// *****************************************************************************
// Función de las hebras (trabajadores)

void funcion_trabajador(MRef<MontonMadera> monton, int id)
{
    for (int i = 0; i < NUM_ACCIONES; i++)
    {
        int accion = aleatorio<0, 2>(); // 0=talar, 1=destruir, 2=descansar
        bool hecho = false;

        switch (accion)
        {
        case 0:
            hecho = monton->talar();
            if (!hecho)
            {
                mtx.lock();
                cout << "🙅‍♂️  Trabajador " << id << " no pudo talar, descansa." << endl;
                mtx.unlock();
            }
            break;

        case 1:
            hecho = monton->destruir();
            if (!hecho)
            {
                mtx.lock();
                cout << "🙅‍♂️  Trabajador " << id << " no pudo destruir, descansa." << endl;
                mtx.unlock();
            }
            break;

        case 2:
            mtx.lock();
            cout << "😴  Trabajador " << id << " descansa." << endl;
            mtx.unlock();
            break;
        }

        this_thread::sleep_for(chrono::milliseconds(aleatorio<MIN_MS, MAX_MS>()));
    }

    mtx.lock();
    cout << "✅  Trabajador " << id << " ha terminado su jornada." << endl;
    mtx.unlock();
}

// *****************************************************************************
// Main

int main()
{
    cout << "------------------------------------------------------" << endl
         << "Ejercicio: 4 trabajadores, 100 maderas (Monitor SU)" << endl
         << "------------------------------------------------------" << endl;

    MRef<MontonMadera> monton = Create<MontonMadera>();

    thread trabajadores[NUM_TRABAJADORES];

    for (int i = 0; i < NUM_TRABAJADORES; i++)
        trabajadores[i] = thread(funcion_trabajador, monton, i);

    for (int i = 0; i < NUM_TRABAJADORES; i++)
        trabajadores[i].join();

    cout << endl
         << "🌲  Simulación terminada. Maderas finales: "
         << monton->consultar() << endl;
}
