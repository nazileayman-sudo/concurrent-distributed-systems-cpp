#include <iostream>
#include <cassert>
#include <thread>
#include <mutex>
#include <random>
#include "scd.h"

using namespace std ;
using namespace scd ;

//**********************************************************************
// Variables globales

const unsigned 
   num_items = 40 ,   // número de items
   tam_vec   = 10 ;   // tamaño del buffer
unsigned  
   cont_prod[num_items] = {0}, // contadores de verificación: para cada dato, número de veces que se ha producido.
   cont_cons[num_items] = {0}, // contadores de verificación: para cada dato, número de veces que se ha consumido.
   siguiente_dato       = 0 ;  // siguiente dato a producir en 'producir_dato' (solo se usa ahí

   int vec [tam_vec];       // vector para los items producidos
   Semaphore libres = tam_vec , // 1 si no hay valor pendiente de leer
          ocupadas     = 0 ; // 1 si hay valor pendiente de leer

   int primera_libre = 0;

   mutex mtx;

//**********************************************************************
// funciones comunes a las dos soluciones (fifo y lifo)
//----------------------------------------------------------------------

unsigned producir_dato()
{
   this_thread::sleep_for( chrono::milliseconds( aleatorio<20,100>() ));
   const unsigned dato_producido = siguiente_dato ;
   siguiente_dato++ ;
   cont_prod[dato_producido] ++ ;
   cout << "producido: " << dato_producido << endl << flush ;
   return dato_producido ;
}
//----------------------------------------------------------------------

void consumir_dato( unsigned dato )
{
   assert( dato < num_items );
   cont_cons[dato] ++ ;
   this_thread::sleep_for( chrono::milliseconds( aleatorio<20,100>() ));

   cout << "                  consumido: " << dato << endl ;

}


//----------------------------------------------------------------------

void test_contadores()
{
   bool ok = true ;
   cout << "comprobando contadores ...." ;
   for( unsigned i = 0 ; i < num_items ; i++ )
   {  if ( cont_prod[i] != 1 )
      {  cout << "error: valor " << i << " producido " << cont_prod[i] << " veces." << endl ;
         ok = false ;
      }
      if ( cont_cons[i] != 1 )
      {  cout << "error: valor " << i << " consumido " << cont_cons[i] << " veces" << endl ;
         ok = false ;
      }
   }
   if (ok)
      cout << endl << flush << "solución (aparentemente) correcta." << endl << flush ;
}

//----------------------------------------------------------------------

void funcion_hebra_productora()
{
   for(int i = 0; i < num_items; i++)
   {
     int dato = producir_dato();  // producir valor
     sem_wait(libres);            // esperar hueco libre
     
     mtx.lock();                  // INICIO sección crítica
     vec[primera_libre] = dato;   // insertar dato
     primera_libre++;             // actualizar índice
     mtx.unlock();                // FIN sección crítica

     sem_signal(ocupadas);        // señalar que hay un dato disponible
   }
}

void funcion_hebra_consumidora()
{
   for(unsigned i = 0; i < num_items; i++)
   {
      int dato;
      sem_wait(ocupadas);          // esperar dato disponible

      mtx.lock();                  // INICIO sección crítica
      primera_libre--;             // decrementar ANTES de leer (LIFO)
      dato = vec[primera_libre];   // leer dato
      mtx.unlock();                // FIN sección crítica

      sem_signal(libres);          // señalar hueco libre
      consumir_dato(dato);
   }
}

//----------------------------------------------------------------------

int main()
{
   cout << "-----------------------------------------------------------------" << endl
        << "Problema de los productores-consumidores (solución LIFO o FIFO ?)." << endl
        << "------------------------------------------------------------------" << endl
        << flush ;

   thread hebra_productora ( funcion_hebra_productora ),
          hebra_consumidora( funcion_hebra_consumidora );

   hebra_productora.join() ;
   hebra_consumidora.join() ;

   test_contadores();
}
