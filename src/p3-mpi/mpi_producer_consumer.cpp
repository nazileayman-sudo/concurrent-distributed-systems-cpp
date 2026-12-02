// -----------------------------------------------------------------------------
//
// MPI Producer-Consumer Exercise
//
// Message-passing implementation of a bounded producer-consumer buffer, with a
// single producer, one buffer process and two consumers.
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
   num_productores       = 1,
   num_consumidores      = 2,
   tam_vector            = 10,
   MAX_RONDAS            = 10;

// Constantes calculadas
const int
   id_buffer             = num_productores,
   num_procesos_esperado = num_productores + 1 + num_consumidores;

// Etiquetas para diferenciar mensajes
const int
   etiq_productor        = 0,
   etiq_consumidor       = 1;
   
// Pesos de cada productor
int peso_mario = 0;
int peso_peach = 0;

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
// Produce tartas en secuencia durante MAX_RONDAS rondas
int producir_tartas(void)
{
   sleep_for( milliseconds( aleatorio<10,100>()) );
   
   int rondas = 0;
   int tarta = 0;

   // si se llega a la ultima ronda se da valor a la tarta y se aumenta el número de rondas
   if (rondas != MAX_RONDAS){
      rondas++;   
      tarta = aleatorio<1,20>();
   }
   
   cout << "MUNDO: Yoshi ha producido una tarta de peso " << tarta << endl << flush;
   return tarta;
}

// ---------------------------------------------------------------------
void funcion_yoshi(void)
{
   for (unsigned int i = 0; i < MAX_RONDAS; i++)
   {
      // producir valor
      int valor_prod = producir_tartas();
      
      // enviamos el valor al buffer
      cout << "Yoshi: Voy a enviar una tarta de peso " << valor_prod << endl << flush;
      MPI_Ssend(&valor_prod, 1, MPI_INT, id_buffer, etiq_productor, MPI_COMM_WORLD);
   }
   
   MPI_Status estado;
   string jugador1;
   string jugador2;
   int peso_mario;
   int peso_peach;
   int peso;
   int codigo_jugador;
   
   // Se recibe el peso y código del primer jugador
   MPI_Recv(&codigo_jugador, 1, MPI_INT, MPI_ANY_SOURCE, etiq_consumidor, MPI_COMM_WORLD, &estado);
   MPI_Recv(&peso, 1, MPI_INT, MPI_ANY_SOURCE, etiq_consumidor, MPI_COMM_WORLD, &estado);
   
   if (codigo_jugador == 0){
      jugador1 = "Mario";
      peso_mario = peso;
   } else {
      jugador1 = "Peach";
      peso_peach = peso;
   }
   
   // Se recibe el peso y código del segundo jugador
   MPI_Recv(&codigo_jugador, 1, MPI_INT, MPI_ANY_SOURCE, etiq_consumidor, MPI_COMM_WORLD, &estado);
   MPI_Recv(&peso, 1, MPI_INT, MPI_ANY_SOURCE, etiq_consumidor, MPI_COMM_WORLD, &estado);
   
   if (jugador1 == "Mario"){
   	jugador2 = "Peach";
   	peso_peach = peso;
   } else {
      jugador2 = "Mario";
      peso_mario = peso;
   }
  
   // Muestra de resultados por pantalla
   cout << "Yoshi: Mario ha enviado sus resultados con un peso total de:" << peso_mario << endl << flush;
   cout << "Yoshi: Peach ha enviado sus resultados con un peso total de:" << peso_peach << endl << flush;
   
   if (peso_mario == peso_peach){
      cout << "Yoshi: Ambos jugadores han empatado" << endl << flush;
   } else if (peso_mario > peso_peach){
      cout << "Yoshi: !FELICIDADES MARIO, ERES EL GANADOR" << endl << flush;
   } else {
      cout << "Yoshi: !FELICIDADES PEACH, ERES LA GANADORA" << endl << flush;
   }  
}

// ---------------------------------------------------------------------
void consumir_tarta(int valor_cons, int num_orden)
{
   string consumidor;
   
   // Determinamos el consumidor y su peso total
   if (num_orden == 1){
      consumidor = "Mario";
      peso_mario += valor_cons;
   } else {
      consumidor = "Peach";
      peso_peach += valor_cons;
   }
   
   sleep_for( milliseconds( aleatorio<110,200>()) );
   
   // Imprimimos por pantalla el jugador y su peso consumido ( tanto la tarta como el total )
   cout << "Jugador: " << consumidor << " ha consumido una tarta de peso " << valor_cons << endl << flush;
   
   cout << "Jugador: " << consumidor << " ha consumido un peso total de " << peso_mario << endl << flush;
}

// ---------------------------------------------------------------------
void funcion_jugador(int num_orden)
{
   string consumidor;
   int cod_consumidor;
   int peticion;
   int valor_rec = 1;
   int peso_total;
   MPI_Status estado;
   
   if (num_orden == 1){
      consumidor = "Mario";
      cod_consumidor = 0;
      peso_total = peso_mario;
   } else {
      consumidor = "Peach";
      cod_consumidor = 1;
      peso_total = peso_peach;
   }
   
   while(valor_rec != 0)
   {
      // Enviar petición con etiqueta de consumidor
      MPI_Ssend(&peticion, 1, MPI_INT, id_buffer, etiq_consumidor, MPI_COMM_WORLD);
      MPI_Recv(&valor_rec, 1, MPI_INT, id_buffer, 0, MPI_COMM_WORLD, &estado);
      
   cout << "Jugador " << consumidor << " ha recibido una tarta de peso " << valor_rec << endl << flush;
      consumir_tarta(valor_rec, num_orden);
   }
   
   // al final enviamos a Yoshi el total de tartas consumidas
   MPI_Send(&cod_consumidor, 1, MPI_INT, estado.MPI_SOURCE, etiq_productor, MPI_COMM_WORLD);
   MPI_Send(&peso_total, 1, MPI_INT, estado.MPI_SOURCE, etiq_productor, MPI_COMM_WORLD);

   
   
}

// ---------------------------------------------------------------------
void funcion_buffer()
{
   int buffer[tam_vector];           // buffer "pila" con celdas ocupadas y vacías
   int valor;                        // valor recibido o enviado
   int top = 0;                      // tope de la "pila"
   int etiq_aceptable;               // etiqueta aceptable
   MPI_Status estado;                // metadatos del mensaje recibido

   for(unsigned int i = 0; i < tam_vector; i++)
   {
      // 1. determinar si puede recibir solo de productores, solo de consumidores, o de ambos
      
      if (top == 0)               // si buffer vacío
         etiq_aceptable = etiq_productor;         // solo productores
      else if (top == tam_vector) // si buffer lleno
         etiq_aceptable = etiq_consumidor;        // solo consumidores
      else                                        // si no vacío ni lleno
         etiq_aceptable = MPI_ANY_TAG;            // cualquier etiqueta

      // 2. recibir un mensaje con la etiqueta aceptable (de cualquier proceso)
      
      MPI_Recv(&valor, 1, MPI_INT, MPI_ANY_SOURCE, etiq_aceptable, MPI_COMM_WORLD, &estado);

      // 3. procesar el mensaje recibido según su etiqueta
      
      switch(estado.MPI_TAG) // leer etiqueta del mensaje en metadatos
      {
         case etiq_productor: // si ha sido un productor: push en buffer
            buffer[top] = valor;
            top++;
            cout << "Buffer ha recibido valor " << valor << " (enviado por yoshi)" << endl;
            break;

         case etiq_consumidor: // si ha sido un consumidor: pop y envio al consumior
            top--;
            valor = buffer[top];
            cout << "Buffer va a enviar valor " << valor << " (a un jugador)" << endl;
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
         // Es un productor
         funcion_yoshi();
      }
      else if (id_propio == id_buffer)
      {
         // Es el buffer
         funcion_buffer();
      }
      else
      {
         // Es un consumidor: calculamos su número de orden
         int num_orden_consumidor = id_propio - id_buffer - 1;
         funcion_jugador(num_orden_consumidor);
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

   // al terminar el proceso, finalizamos MPI
   MPI_Finalize();
   return 0;
}
