// -----------------------------------------------------------------------------
//
// Sistemas concurrentes y Distribuidos.
// Práctica 3. Versión LIFO del productor-consumidor con proceso buffer.
//
// Archivo: prodcons_lifo.cpp
//
// -----------------------------------------------------------------------------

#include <iostream>
#include <thread>
#include <random>
#include <chrono>
#include <mpi.h>

using namespace std;
using namespace std::this_thread;
using namespace std::chrono;

// -----------------------------------------------------------------------------
// Configuración del sistema
// -----------------------------------------------------------------------------

const int num_items = 20;
const int num_productores = 4;
const int num_consumidores = 4;

const int id_buffer = 0;

// rangos
const int primer_productor  = 1;
const int primer_consumidor = 1 + num_productores;

// Total de procesos esperados
const int num_procesos_esperado = 1 + num_productores + num_consumidores;

// -----------------------------------------------------------------------------
// Generación aleatoria
// -----------------------------------------------------------------------------

template<int min, int max>
int aleatorio()
{
    static default_random_engine generador((random_device())());
    static uniform_int_distribution<int> dist(min, max);
    return dist(generador);
}

// -----------------------------------------------------------------------------
// Producción y consumo
// -----------------------------------------------------------------------------

int producir(int id)
{
    static int contador[num_productores] = {0};
    sleep_for(milliseconds(aleatorio<10,200>()));
    int valor = contador[id - primer_productor] + 1;
    contador[id - primer_productor]++;

    cout << "Productor " << id << " produce valor " << valor << endl << flush;
    return valor;
}

void consumir(int valor, int id)
{
    sleep_for(milliseconds(aleatorio<10,200>()));
    cout << "Consumidor " << id << " consume valor " << valor << endl << flush;
}

// -----------------------------------------------------------------------------
// Funciones de roles
// -----------------------------------------------------------------------------

void funcion_productor(int id)
{
    for (unsigned int i = 0; i < num_items / num_productores; i++)
    {
        int valor = producir(id);
        cout << "Productor " << id << " envía valor " << valor << endl << flush;
        MPI_Ssend(&valor, 1, MPI_INT, id_buffer, 0, MPI_COMM_WORLD);
    }
}

void funcion_consumidor(int id)
{
    int peticion = 1;
    int valor;
    MPI_Status estado;

    for (unsigned int i = 0; i < num_items / num_consumidores; i++)
    {
        MPI_Ssend(&peticion, 1, MPI_INT, id_buffer, 1, MPI_COMM_WORLD);
        MPI_Recv(&valor, 1, MPI_INT, id_buffer, 2, MPI_COMM_WORLD, &estado);

        cout << "Consumidor " << id << " recibe valor " << valor << endl << flush;
        consumir(valor, id);
    }
}

void funcion_buffer()
{
    const int tam_buffer = 10;
    int buffer[tam_buffer];
    int top = 0;               // número de elementos, también índice del siguiente libre (LIFO)
    MPI_Status estado;

    int num_total = num_items;

    while (num_total > 0)
    {
        int tag_aceptable;

        // buffer vacío → solo aceptamos productores
        if (top == 0)
            tag_aceptable = 0;

        // buffer lleno → solo aceptamos consumidores
        else if (top == tam_buffer)
            tag_aceptable = 1;

        // en cualquier otro caso → cualquiera
        else
            tag_aceptable = MPI_ANY_TAG;

        int valor;
        MPI_Recv(&valor, 1, MPI_INT, MPI_ANY_SOURCE, tag_aceptable,
                 MPI_COMM_WORLD, &estado);

        // PRODUCTOR envía valor (tag=0) → PUSH al stack
        if (estado.MPI_TAG == 0)
        {
            buffer[top] = valor;
            top++;

            cout << "Buffer (LIFO) recibe valor " << valor
                 << " de productor " << estado.MPI_SOURCE << endl;
        }
        // CONSUMIDOR pide valor (tag=1) → POP del stack
        else if (estado.MPI_TAG == 1)
        {
            top--;
            int valor_enviar = buffer[top];

            MPI_Ssend(&valor_enviar, 1, MPI_INT, estado.MPI_SOURCE, 2,
                      MPI_COMM_WORLD);

            cout << "Buffer (LIFO) envía valor " << valor_enviar
                 << " a consumidor " << estado.MPI_SOURCE << endl;

            num_total--;
        }
    }
}

// -----------------------------------------------------------------------------
// Main
// -----------------------------------------------------------------------------

int main(int argc, char* argv[])
{
    int id, nump;

    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &id);
    MPI_Comm_size(MPI_COMM_WORLD, &nump);

    if (nump != num_procesos_esperado)
    {
        if (id == 0)
            cout << "ERROR: se esperaban " << num_procesos_esperado
                 << " procesos." << endl;
        MPI_Finalize();
        return 0;
    }

    if (id == id_buffer)
        funcion_buffer();
    else if (id >= primer_productor && id < primer_consumidor)
        funcion_productor(id);
    else
        funcion_consumidor(id);

    MPI_Finalize();
    return 0;
}
