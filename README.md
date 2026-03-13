# Práctica: PageRank con Apache Spark

Máster en Big Data  
Asignatura: Computación en Sistemas Distribuidos  

Autor: Gianfranco Tomaino  
Profesor: Rafael Valenzuela  
Curso académico: 2025–2026

---

# Descripción

Esta práctica implementa el algoritmo **PageRank** utilizando **Apache Spark** para analizar la importancia relativa de un conjunto de páginas web representadas mediante un grafo dirigido.

El objetivo es demostrar cómo un algoritmo de análisis de grafos puede ejecutarse eficientemente en un entorno de **computación distribuida**, utilizando Spark como motor de procesamiento.

El algoritmo se ejecuta iterativamente sobre un conjunto de enlaces entre páginas, calculando el ranking de cada nodo según el número y la calidad de los enlaces entrantes.

---

# Algoritmo PageRank

El algoritmo PageRank fue propuesto originalmente por **Larry Page y Sergey Brin** como parte del motor de búsqueda Google.

La formulación utilizada es:

\[
R(p) = \frac{1-d}{N} + d \sum_{q \in M(p)} \frac{R(q)}{L(q)}
\]

donde:

- \(R(p)\) → PageRank de la página \(p\)
- \(d\) → factor de amortiguación (damping factor), normalmente **0.85**
- \(N\) → número total de páginas
- \(M(p)\) → conjunto de páginas que enlazan a \(p\)
- \(L(q)\) → número de enlaces salientes de la página \(q\)

El algoritmo se ejecuta de forma **iterativa hasta converger**.

---

# Dataset

El dataset utilizado en la práctica es:
links.txt

Este archivo contiene pares de páginas que representan enlaces en el grafo:
source destination

Ejemplo:

A B
A C
B C
C A
D C
E B
E D

Este conjunto de datos define un **grafo dirigido de 5 nodos**.

---

# Arquitectura del sistema

La práctica se ejecuta sobre un **cluster Spark desplegado con Docker**.

Arquitectura:
Docker
 ├─ spark-master
 └─ spark-worker

Componentes:
- Apache Spark 3.5
- Python
- Docker
- Docker Compose

El cluster se compone de:
- **1 Spark Master**
- **1 Spark Worker**

---

# Estructura del proyecto

pagerank/
│
├── app/
│ ├── pagerank.py
│ └── grafo.py
│
├── data/
│ └── links.txt
│
├── output/
│
├── docker-compose.yml
│
└── README.md

---

# Despliegue del entorno

Para iniciar el cluster Spark:
docker compose up -d

Verificar que los contenedores están activos:
docker ps

Deberían aparecer:
spark-master
spark-worker
Interfaces web de Spark

Spark proporciona interfaces web para monitorizar el cluster.

Spark Master: http://localhost:8080
Spark Worker: http://localhost:8081

Estas interfaces permiten observar:
nodos del cluster
aplicaciones ejecutadas
recursos utilizados
ejecutores activos

# Ejecución del algoritmo

El algoritmo PageRank se ejecuta mediante spark-submit.

Ejemplo de ejecución:
docker exec -it spark-master /opt/spark/bin/spark-submit \
--master spark://spark-master:7077 \
/app/pagerank.py /data/links.txt 20 0.85

Parámetros:
pagerank.py <dataset> <iteraciones> <damping>

Ejemplo:
/data/links.txt
20 iteraciones
damping = 0.85
Proceso de cálculo

El algoritmo realiza los siguientes pasos:
Construcción del grafo de enlaces
Inicialización del ranking de cada página
Cálculo del número de enlaces salientes
Iteración del algoritmo PageRank
Actualización del ranking en cada iteración
Ordenación final de las páginas por ranking

Spark ejecuta estas operaciones de forma distribuida utilizando:

RDD transformations
joins
groupBy
reduce operations

Resultados
Tras 20 iteraciones, el ranking obtenido es:

Página	PageRank
C	0.4023
A	0.3805
B	0.2087
D	0.1336
E	0.0300

Interpretación:
C es la página más importante porque recibe múltiples enlaces.
A ocupa la segunda posición por recibir enlaces desde páginas relevantes.
E obtiene el ranking más bajo debido a la ausencia de enlaces entrantes.

# Persistencia de resultados

Los resultados se almacenan en:
/output/pagerank

Spark genera:
part-00000-*.csv
_SUCCESS

Contenido del CSV:
page,rank
C,0.4023
A,0.3805
B,0.2087
D,0.1336
E,0.0300

# Tecnologías utilizadas

Apache Spark
Python
Docker
Docker Compose
NetworkX (visualización del grafo)
Matplotlib

# Referencias

Brin, S., & Page, L. (1998). The anatomy of a large-scale hypertextual web search engine.
Page, L., Brin, S., Motwani, R., & Winograd, T. (1999). The PageRank citation ranking.
Leskovec, J., Rajaraman, A., & Ullman, J. D. (2020). Mining of Massive Datasets.
Zaharia, M. et al. (2010). Spark: Cluster computing with working sets.
Apache Software Foundation. Apache Spark Documentation.
