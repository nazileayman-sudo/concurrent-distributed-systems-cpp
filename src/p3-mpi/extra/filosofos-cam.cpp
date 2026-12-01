// -----------------------------------------------------------------------------
//
// Sistemas concurrentes y Distribuidos.
// Práctica 3. Implementación de algoritmos distribuidos con MPI
//
// Archivo: filosofos-cam.cpp
// Implementación del problema de los filósofos CON CAMARERO.
// VERSIÓN SIN INTERBLOQUEO usando proceso camarero
//
// SOLUCIÓN: Un proceso camarero controla que nunca haya más de 4 filósofos
// sentados simultáneamente, evitando así el interbloqueo.
//
// mpicxx -std=c++11 filosofos-cam.cpp -o filosofos-cam
// mpirun -np 11 ./filosofos-cam
//
// -----------------------------------------------------------------------------

#include <mpi.h>
#include <thread> // this_thread::sleep_for
#include <random> // dispositivos, generadores y distribuciones aleatorias
#include <chrono> // duraciones (duration), unidades de tiempo
#include <iostream>

using namespace std;
using namespace std::this_thread;
using namespace std::chrono;

const int
   num_filosofos = 5,               // número de filósofos 
   num_filo_ten  = 2*num_filosofos, // número de filósofos y tenedores 
   id_camarero   = num_filo_ten,    // identificador del camarero
   num_procesos  = num_filo_ten + 1;// número de procesos total (filo + ten + camarero)

// Etiquetas para diferenciar mensajes al camarero
const int
   etiq_sentarse     = 0,
   etiq_levantarse   = 1;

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
void funcion_filosofos( int id )
{
  int id_ten_izq = (id+1)              % num_filo_ten, // id. tenedor izq.
      id_ten_der = (id+num_filo_ten-1) % num_filo_ten; // id. tenedor der.
  int valor = 1; // valor a enviar (no importa el contenido)

  while ( true )
  {
    // 1. SENTARSE (solicitar permiso al camarero)
    cout << "Filósofo " << id << " solicita sentarse" << endl;
    MPI_Ssend(&valor, 1, MPI_INT, id_camarero, etiq_sentarse, MPI_COMM_WORLD);

    // 2. SOLICITAR TENEDOR IZQUIERDO
    cout << "Filósofo " << id << " solicita ten. izq." << id_ten_izq << endl;
    MPI_Ssend(&valor, 1, MPI_INT, id_ten_izq, 0, MPI_COMM_WORLD);

    // 3. SOLICITAR TENEDOR DERECHO
    cout << "Filósofo " << id << " solicita ten. der." << id_ten_der << endl;
    MPI_Ssend(&valor, 1, MPI_INT, id_ten_der, 0, MPI_COMM_WORLD);

    // 4. COMER
    cout << "Filósofo " << id << " comienza a comer" << endl;
    sleep_for( milliseconds( aleatorio<10,100>() ) );

    // 5. SOLTAR TENEDOR IZQUIERDO
    cout << "Filósofo " << id << " suelta ten. izq. " << id_ten_izq << endl;
    MPI_Ssend(&valor, 1, MPI_INT, id_ten_izq, 0, MPI_COMM_WORLD);

    // 6. SOLTAR TENEDOR DERECHO
    cout << "Filósofo " << id << " suelta ten. der. " << id_ten_der << endl;
    MPI_Ssend(&valor, 1, MPI_INT, id_ten_der, 0, MPI_COMM_WORLD);

    // 7. LEVANTARSE (notificar al camarero)
    cout << "Filósofo " << id << " se levanta de la mesa" << endl;
    MPI_Ssend(&valor, 1, MPI_INT, id_camarero, etiq_levantarse, MPI_COMM_WORLD);

    // 8. PENSAR
    cout << "Filosofo " << id << " comienza a pensar" << endl;
    sleep_for( milliseconds( aleatorio<10,100>() ) );
  }
}

// ---------------------------------------------------------------------
void funcion_tenedores( int id )
{
  int valor, id_filosofo;  // valor recibido, identificador del filósofo
  MPI_Status estado;       // metadatos de las dos recepciones

  while ( true )
  {
    // RECIBIR PETICIÓN de cualquier filósofo
    MPI_Recv(&valor, 1, MPI_INT, MPI_ANY_SOURCE, 0, MPI_COMM_WORLD, &estado);
    
    // GUARDAR el id del filósofo emisor
    id_filosofo = estado.MPI_SOURCE;
    cout << "Ten. " << id << " ha sido cogido por filo. " << id_filosofo << endl;

    // RECIBIR LIBERACIÓN del mismo filósofo
    MPI_Recv(&valor, 1, MPI_INT, id_filosofo, 0, MPI_COMM_WORLD, &estado);
    cout << "Ten. " << id << " ha sido liberado por filo. " << id_filosofo << endl;
  }
}

// ---------------------------------------------------------------------
void funcion_camarero()
{
  int num_sentados = 0;     // número de filósofos sentados actualmente
  int valor;                // valor recibido (no se usa)
  int etiq_aceptable;       // etiqueta aceptable para recibir
  MPI_Status estado;        // metadatos del mensaje recibido

  while ( true )
  {
    // 1. Determinar qué tipo de mensajes puede aceptar
    
    if (num_sentados < 4)
    {
      // Puede aceptar tanto sentarse como levantarse
      etiq_aceptable = MPI_ANY_TAG;
    }
    else
    {
      // Solo puede aceptar levantarse (ya hay 4 sentados)
      etiq_aceptable = etiq_levantarse;
    }

    // 2. Recibir un mensaje con la etiqueta aceptable
    
    MPI_Recv(&valor, 1, MPI_INT, MPI_ANY_SOURCE, etiq_aceptable, MPI_COMM_WORLD, &estado);

    // 3. Procesar el mensaje según su etiqueta
    
    switch(estado.MPI_TAG)
    {
      case etiq_sentarse:
        num_sentados++;
        cout << "Camarero: filósofo " << estado.MPI_SOURCE << " se sienta (sentados: " 
             << num_sentados << ")" << endl;
        break;

      case etiq_levantarse:
        num_sentados--;
        cout << "Camarero: filósofo " << estado.MPI_SOURCE << " se levanta (sentados: " 
             << num_sentados << ")" << endl;
        break;
    }
  }
}

// ---------------------------------------------------------------------
int main( int argc, char** argv )
{
   int id_propio, num_procesos_actual;

   MPI_Init( &argc, &argv );
   MPI_Comm_rank( MPI_COMM_WORLD, &id_propio );
   MPI_Comm_size( MPI_COMM_WORLD, &num_procesos_actual );

   if ( num_procesos == num_procesos_actual )
   {
      // ejecutar la función correspondiente a 'id_propio'
      if ( id_propio == id_camarero )    // si es el camarero
         funcion_camarero();
      else if ( id_propio % 2 == 0 )     // si es par
         funcion_filosofos( id_propio ); //   es un filósofo
      else                               // si es impar
         funcion_tenedores( id_propio ); //   es un tenedor
   }
   else
   {
      if ( id_propio == 0 ) // solo el primero escribe error
      { 
         cout << "el número de procesos esperados es:    " << num_procesos << endl
              << "el número de procesos en ejecución es: " << num_procesos_actual << endl
              << "(programa abortado)" << endl;
      }
   }

   MPI_Finalize();
   return 0;
}