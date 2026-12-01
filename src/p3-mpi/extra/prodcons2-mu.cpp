// -----------------------------------------------------------------------------
//
// Sistemas concurrentes y Distribuidos.
// Práctica 3. Implementación de algoritmos distribuidos con MPI
//
// Archivo: prodcons2-mu.cpp
// Implementación del problema del productor-consumidor con
// un proceso intermedio que gestiona un buffer finito y recibe peticiones
// en orden arbitrario
// (versión con MÚLTIPLES productores y MÚLTIPLES consumidores)
//
// mpicxx -std=c++11 prodcons2-mu.cpp -o prodcons2-mu
// mpirun -np 10 ./prodcons2-mu
//
// -----------------------------------------------------------------------------

#include <iostream>
#include <thread> // this_thread::sleep_for
#include <random> // dispositivos, generadores y distribuciones aleatorias
#include <chrono> // duraciones (duration), unidades de tiempo
#include <mpi.h>

using namespace std;
using namespace std::this_thread ;
using namespace std::chrono ;

// Constantes para el número de productores y consumidores
const int
   num_productores       = 4,
   num_consumidores      = 5,
   num_items             = 40,  // Debe ser múltiplo de num_productores y num_consumidores
   tam_vector            = 10;

// Constantes calculadas
const int
   id_buffer             = num_productores,
   num_procesos_esperado = num_productores + 1 + num_consumidores;

// Etiquetas para diferenciar mensajes
const int
   etiq_productor        = 0,
   etiq_consumidor       = 1;

//**********************************************************************
// plantilla de función para generar un entero aleatorio uniformemente
// distribuido entre dos valores enteros, ambos incluidos
//----------------------------------------------------------------------

template< int min, int max > int aleatorio()
{
  static default_random_engine generador( (random_device())() );
  static uniform_int_distribution<int> distribucion_uniforme( min, max ) ;
  return distribucion_uniforme( generador );
}

// ---------------------------------------------------------------------
// Produce números en secuencia según el número de orden del productor
int producir(int num_orden)
{
   static int contadores[num_productores] = {0};
   sleep_for( milliseconds( aleatorio<10,100>()) );
   
   int items_por_productor = num_items / num_productores;
   int valor = num_orden * items_por_productor + contadores[num_orden];
   contadores[num_orden]++;
   
   cout << "Productor " << num_orden << " ha producido valor " << valor << endl << flush;
   return valor;
}

// ---------------------------------------------------------------------
void funcion_productor(int num_orden)
{
   int items_por_productor = num_items / num_productores;
   
   for (unsigned int i = 0; i < items_por_productor; i++)
   {
      // producir valor
      int valor_prod = producir(num_orden);
      // enviar valor con etiqueta de productor
      cout << "Productor " << num_orden << " va a enviar valor " << valor_prod << endl << flush;
      MPI_Ssend(&valor_prod, 1, MPI_INT, id_buffer, etiq_productor, MPI_COMM_WORLD);
   }
}

// ---------------------------------------------------------------------
void consumir(int valor_cons, int num_orden)
{
   // espera bloqueada
   sleep_for( milliseconds( aleatorio<110,200>()) );
   cout << "Consumidor " << num_orden << " ha consumido valor " << valor_cons << endl << flush;
}

// ---------------------------------------------------------------------
void funcion_consumidor(int num_orden)
{
   int peticion;
   int valor_rec = 1;
   MPI_Status estado;
   
   int items_por_consumidor = num_items / num_consumidores;

   for(unsigned int i = 0; i < items_por_consumidor; i++)
   {
      // Enviar petición con etiqueta de consumidor
      MPI_Ssend(&peticion, 1, MPI_INT, id_buffer, etiq_consumidor, MPI_COMM_WORLD);
      MPI_Recv(&valor_rec, 1, MPI_INT, id_buffer, 0, MPI_COMM_WORLD, &estado);
      cout << "Consumidor " << num_orden << " ha recibido valor " << valor_rec << endl << flush;
      consumir(valor_rec, num_orden);
   }
}

// ---------------------------------------------------------------------
void funcion_buffer()
{
   int buffer[tam_vector];           // buffer con celdas ocupadas y vacías
   int valor;                        // valor recibido o enviado
   int primera_libre = 0;            // índice de primera celda libre
   int primera_ocupada = 0;          // índice de primera celda ocupada
   int num_celdas_ocupadas = 0;      // número de celdas ocupadas
   int etiq_aceptable;               // etiqueta aceptable
   MPI_Status estado;                // metadatos del mensaje recibido

   for(unsigned int i = 0; i < num_items * 2; i++)
   {
      // 1. determinar si puede recibir solo de productores, solo de consumidores, o de ambos
      
      if (num_celdas_ocupadas == 0)               // si buffer vacío
         etiq_aceptable = etiq_productor;         // solo productores
      else if (num_celdas_ocupadas == tam_vector) // si buffer lleno
         etiq_aceptable = etiq_consumidor;        // solo consumidores
      else                                        // si no vacío ni lleno
         etiq_aceptable = MPI_ANY_TAG;            // cualquier etiqueta

      // 2. recibir un mensaje con la etiqueta aceptable (de cualquier proceso)
      
      MPI_Recv(&valor, 1, MPI_INT, MPI_ANY_SOURCE, etiq_aceptable, MPI_COMM_WORLD, &estado);

      // 3. procesar el mensaje recibido según su etiqueta
      
      switch(estado.MPI_TAG) // leer etiqueta del mensaje en metadatos
      {
         case etiq_productor: // si ha sido un productor: insertar en buffer
            buffer[primera_libre] = valor;
            primera_libre = (primera_libre + 1) % tam_vector;
            num_celdas_ocupadas++;
            cout << "Buffer ha recibido valor " << valor << " (enviado por productor " 
                 << estado.MPI_SOURCE << ")" << endl;
            break;

         case etiq_consumidor: // si ha sido un consumidor: extraer y enviarle
            valor = buffer[primera_ocupada];
            primera_ocupada = (primera_ocupada + 1) % tam_vector;
            num_celdas_ocupadas--;
            cout << "Buffer va a enviar valor " << valor << " (al consumidor " 
                 << estado.MPI_SOURCE << ")" << endl;
            MPI_Ssend(&valor, 1, MPI_INT, estado.MPI_SOURCE, 0, MPI_COMM_WORLD);
            break;
      }
   }
}

// ---------------------------------------------------------------------
int main(int argc, char *argv[])
{
   int id_propio, num_procesos_actual;

   // inicializar MPI, leer identif. de proceso y número de procesos
   MPI_Init(&argc, &argv);
   MPI_Comm_rank(MPI_COMM_WORLD, &id_propio);
   MPI_Comm_size(MPI_COMM_WORLD, &num_procesos_actual);

   if (num_procesos_esperado == num_procesos_actual)
   {
      // ejecutar la operación apropiada a 'id_propio'
      if (id_propio < num_productores)
      {
         // Es un productor: calcular su número de orden
         funcion_productor(id_propio);
      }
      else if (id_propio == id_buffer)
      {
         // Es el buffer
         funcion_buffer();
      }
      else
      {
         // Es un consumidor: calcular su número de orden
         int num_orden_consumidor = id_propio - id_buffer - 1;
         funcion_consumidor(num_orden_consumidor);
      }
   }
   else
   {
      if (id_propio == 0) // solo el primero escribe error
      {
         cout << "El número de procesos esperados es:    " << num_procesos_esperado << endl
              << "El número de procesos en ejecución es: " << num_procesos_actual << endl
              << "(programa abortado)" << endl;
      }
   }

   // al terminar el proceso, finalizar MPI
   MPI_Finalize();
   return 0;
}