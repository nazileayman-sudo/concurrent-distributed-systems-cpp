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
mpicxx -std=c++17 src/p3-mpi/mpi_exam_tartas.cpp -o mpi_exam
```

## Run

```bash
./prodcons_fifo
mpirun -np 4 ./mpi_exam
```

## Notes

The examples use POSIX threads and semaphores, so Linux or WSL is the easiest environment. The MPI part needs OpenMPI or MPICH installed.

## License

MIT — see [LICENSE](LICENSE).
