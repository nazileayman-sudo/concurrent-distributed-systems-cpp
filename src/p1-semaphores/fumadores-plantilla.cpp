#include <iostream>
#include <cassert>
#include <thread>
#include <climits>
#include <mutex>
#include <random> // dispositivos, generadores y distribuciones aleatorias
#include <chrono> // duraciones (duration), unidades de tiempo
#include "scd.h"

using namespace std ;
using namespace scd ;

// numero de fumadores 
const int num_fumadores = 3 ;

const int tam_vector = 10;

const int infinito = INT_MAX;

const int num_iteraciones = 10 ;

bool FIN_PRODUCCION = false;

Semaphore mostr_vacio = 1 ;
Semaphore ingr_disp[num_fumadores] = {0, 0, 0} ;


int vec[tam_vector];

//-------------------------------------------------------------------------
// Función que simula la acción de producir un ingrediente, como un retardo
// aleatorio de la hebra (devuelve número de ingrediente producido)
int producir_ingrediente()
{
   // calcular milisegundos aleatorios de duración de la acción de fumar)
   chrono::milliseconds duracion_produ( aleatorio<10,100>() );
   // informa de que comienza a producir
   cout << "Estanquero : empieza a producir ingrediente (" << duracion_produ.count() << " milisegundos)" << endl;
   // espera bloqueada un tiempo igual a ''duracion_produ' milisegundos
   this_thread::sleep_for( duracion_produ );
   const int num_ingrediente = aleatorio<0,num_fumadores-1>() ;
   // informa de que ha terminado de producir
   cout << "Estanquero : termina de producir ingrediente " << num_ingrediente << endl;
   return num_ingrediente ;
}
//----------------------------------------------------------------------
// función que ejecuta la hebra del estanquero
void funcion_hebra_estanquero(  )
{ 

   for(int i = 0; i < num_iteraciones * num_fumadores; i++)
   {  
      //int dato = producir_ingrediente();
      int tabaco = aleatorio<0, num_fumadores-1>();
      sem_wait(mostr_vacio);
      //vec[]
      sem_signal(ingr_disp[tabaco]);
   }

   FIN_PRODUCCION = true;

   for (int i = 0; i < num_fumadores; i++)
      sem_signal(ingr_disp[i]);

}


//-------------------------------------------------------------------------
// Función que simula la acción de fumar, como un retardo aleatoria de la hebra
void fumar( int num_fumador )
{
   // calcular milisegundos aleatorios de duración de la acción de fumar)
   chrono::milliseconds duracion_fumar( aleatorio<20,200>() );
   // informa de que comienza a fumar
    cout << "Fumador " << num_fumador << "  :"
          << " empieza a fumar (" << duracion_fumar.count() << " milisegundos)" << endl;
   // espera bloqueada un tiempo igual a ''duracion_fumar' milisegundos
   this_thread::sleep_for( duracion_fumar );
   // informa de que ha terminado de fumar
    cout << "Fumador " << num_fumador << "  : termina de fumar, comienza espera de ingrediente." << endl;
}
//----------------------------------------------------------------------
// función que ejecuta la hebra del fumador
void  funcion_hebra_fumador( int num_fumador )
{

   for(int i = 0; i < infinito; i++)
   {
      if (!FIN_PRODUCCION){
      sem_wait(ingr_disp[num_fumador]);
      sem_signal(mostr_vacio);
      fumar(num_fumador);
      }
   }
}

int main()
{
   thread hebra_estanquero(funcion_hebra_estanquero);
   thread hebras_fumadores[num_fumadores];
   
   for(int i = 0; i < num_fumadores; i++)
      hebras_fumadores[i] = thread(funcion_hebra_fumador, i);
   
   hebra_estanquero.join();

   for(int i = 0; i < num_fumadores; i++)
      hebras_fumadores[i].join();
}