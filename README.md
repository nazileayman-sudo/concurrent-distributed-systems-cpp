# Concurrent & Distributed Systems – C++ Labs

## Overview
This repository consolidates C++ concurrency and distributed-systems exercises covering shared-memory synchronization and MPI message passing. It includes classic synchronization problems and small distributed communication examples, demonstrating the ability to reason about correctness, coordination, and performance in concurrent systems.

## Features
- **Semaphore-based synchronization**: producer-consumer and smokers problems.
- **Monitor-based synchronization**: Hoare monitor patterns and classic coordination problems.
- **MPI message passing**: point-to-point communication with tags, producers, buffers, and consumers.
- **Classic systems problems**: producer-consumer, readers-writers patterns, dining philosophers, and MPI coordination examples.

## Technologies
- C++17
- POSIX threads / `std::thread`
- Semaphores and monitors
- MPI (OpenMPI/MPICH compatible)

## Project Structure
```text
concurrent-distributed-systems-cpp/
├── src/
│   ├── p1-semaphores/      # Semaphore-based exercises
│   ├── p2-monitors/        # Monitor-based exercises
│   └── p3-mpi/             # MPI exercises and example solutions
├── include/                # Shared SCD utilities
├── docs/
├── .gitignore
└── README.md
```

## Installation
### Prerequisites
- C++17 compiler
- MPI implementation (`mpicxx`, `mpirun`) for MPI examples
- Linux/WSL recommended

### Clone
```bash
git clone <repository-url>
cd concurrent-distributed-systems-cpp
```

## Build
### Semaphore/monitor examples
```bash
g++ -std=c++17 -pthread src/p1-semaphores/prodcons-FIFO.cpp include/scd.cpp -Iinclude -o prodcons_fifo
```

### MPI example
```bash
mpicxx -std=c++17 src/p3-mpi/mpi_exam_tartas.cpp -o mpi_exam
```

## Usage
```bash
./prodcons_fifo
mpirun -np 4 ./mpi_exam
```

## Learning Outcomes
- Identified and prevented race conditions and deadlocks.
- Applied semaphores, monitors, and message passing appropriately.
- Designed concurrent solutions with clear synchronization invariants.
- Gained practical experience with distributed process communication.

## Future Improvements
- Add a unified CMake/Make build system.
- Add automated stress tests and deadlock detection scenarios.
- Document each exercise with problem statement and synchronization rationale.
- Separate reusable library code from exercise entry points.

## Attribution
See [ATTRIBUTION.md](ATTRIBUTION.md) for course/student attribution notes.

## License
This project is licensed under the MIT License. See [LICENSE](LICENSE).
