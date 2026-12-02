# Concurrent and Distributed Systems (C++)

This repository contains C++ exercises from a concurrent and distributed systems course. I grouped the semaphore, monitor and MPI parts here so I could keep the examples together.

## What's inside

- `src/p1-semaphores/`: producer-consumer and smokers problems using semaphores.
- `src/p2-monitors/`: monitor-based synchronization examples.
- `src/p3-mpi/`: MPI message-passing exercises, including producer-consumer and philosopher examples.
- `include/`: shared `scd` utilities used by the exercises.

## Build

For the semaphore and monitor examples:

```bash
g++ -std=c++17 -pthread src/p1-semaphores/prodcons-FIFO.cpp include/scd.cpp -Iinclude -o prodcons_fifo
```

For the MPI example you need an MPI implementation (`mpicxx`, `mpirun`):

```bash
mpicxx -std=c++17 src/p3-mpi/mpi_producer_consumer.cpp -o mpi_producer_consumer
```

## Run

```bash
./prodcons_fifo
mpirun -np 4 ./mpi_producer_consumer
```

## Notes

The examples use POSIX threads and semaphores, so Linux or WSL is the easiest environment. The MPI part needs OpenMPI or MPICH installed.

## Third-party code

The `scd` semaphore and monitor utilities (`include/scd.*`, `src/p1-semaphores/scd.*`, `src/p2-monitors/scd.*`) are by Carlos Ureña and are licensed under the GNU General Public License, version 3 or later. Their original copyright and licence notices are retained. See [ATTRIBUTION.md](ATTRIBUTION.md).

## License

GPL-3.0-or-later — see [LICENSE](LICENSE).
