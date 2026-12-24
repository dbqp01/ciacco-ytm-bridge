# Ola 5 — verificación Release: cache persistente y warmup

## Método y alcance

Referencia funcional `bc0d7c9`, candidato integrado de Ola 5. Windows x86_64 GNU, Intel Core i5-12450HX (8 núcleos / 12 procesadores lógicos), `rustc 1.99.1`. Se construyen fixtures Release privados con el mismo módulo de prueba en copias de fuente aisladas; el binario distribuible se construye por separado, sin endpoints de prueba ni backdoors. Las copias no son worktrees y no contienen perfiles de usuario ni sesiones. BotGuard desactivado en el fixture, proxies bloquean tráfico externo y solo se permiten orígenes loopback controlados por la prueba.

```powershell
.\bench\windows-wave5.ps1 -Baseline bc0d7c9 -Repetitions 3
```

Cada variante y ronda lanza un proceso seed y **otro proceso OS nuevo** con los mismos archivos sintéticos. Corpus objetivo: 24 fichas de artista con 16 canciones, 8 álbumes, 4 playlists, 6 artistas relacionados, biografía y registros de artwork; 24 textos dummy de letra. Cold miss es el tiempo de `PublicDisk::get` sobre una clave ausente, **no** una consulta a Internet. Se mide también publicación y lectura de verificación. `put` es best-effort y no devuelve estado de admisión: se contabiliza el primer intento verificado, un máximo de ocho intentos locales por fila, la población confirmada y las entradas que no se consiguen persistir. Los tiempos write+verify incluyen reintentos. En el segundo proceso se invocan las rutas HTTP reales de artista/letra sobre loopback para esa población confirmada, comprobando igualdad JSON de cada hit y reportando la latencia de fallos por separado. Se retira (rename exclusivo dentro del directorio sintético) la caché pública de disco antes de repetir las letras para distinguir hits RAM de persistencia. El estado sin datos, tras seed, al reinicio, tras lecturas persistentes/RAM y tras Range se mide mediante `PrivateUsage` y working set Win32.

Warmup: POST real `/v1/streams/warmup` y GET real `/v1/audio/{id}` con rango inicial de 65.536 bytes, verificando código 206, `Content-Range`, bytes exactos y número de solicitudes al mock upstream. Se ensayan 6 pares fríos/calientes por proceso con 0 ms y con 20 ms de demora artificial por solicitud, alternando el orden. La fuente y sus bytes son sintéticos; el resolvedor real no es invocado. Se mide separadamente warmup, primera respuesta Range y suma de ambos. Las cifras demuestran comportamiento de caché/solapamiento de trabajo bajo las condiciones del fixture, no latencia real de YouTube ni reproducción audible.

Los percentiles se calculan dentro de cada proceso (p50/p95); la tabla final usa la mediana entre las tres rondas alternadas. No se ejecutan otras compilaciones durante el muestreo.

## Ejecutable de producción

El candidato integrado se compiló por separado mediante `cargo build --release --locked`: **exit 0**, 55,8468 s de reloj (Cargo: 55,70 s). `ciacco-ytm-bridge.exe` mide **18.873.856 bytes** (aprox. 18,00 MiB), SHA-256 `a693fc9863090f7aafcba3cf5541cce359f2274672cc69a4c4bdac688212d3cf`. No se lanzó el sidecar distribuible para medir rutas: el código de fixture solo se incluye en las copias temporales, no en este binario. No se modificaron versiones ni el lock para el benchmark.

Tras aplicar únicamente el formato final al código integrado (sin cambios
funcionales respecto de las muestras), se ejecutó nuevamente
`cargo build --release --locked`: **exit 0**, 98,3970 s de reloj (incluye
espera del target al enlazar ARM64). La distribución final conserva exactamente
**18.873.856 bytes**; SHA-256 final
`a45706dd6388988f496b6641a11ce106e3d48be475e6a42a836163778ba1617f`.
El hash anterior corresponde a la compilación anterior a rustfmt; el tamaño
no cambió y las mediciones sintéticas previas se mantienen como tales.
## Resultado controlado: 3 pares A/B, 12 procesos

Los fixtures finales se construyeron en 47,36 s (baseline) y 46,67 s (candidato). Las copias candidatas se verificaron después: los ocho archivos de `src` distintos de `main.rs` y `Cargo.lock` coinciden por SHA-256 con el árbol integrado; `main.rs` coincide después de aplicar únicamente el adaptador privado y la inclusión del fixture. **12/12 procesos completaron las pruebas**, seis de seed y seis reiniciados. Datos brutos numéricos auditados (sin IDs de recursos, rutas, nombres ni credenciales): [verification-ola5-data.json](verification-ola5-data.json).

### Población y fiabilidad de la caché

| Magnitud (3 seeds por variante) | Baseline | Candidato |
|---|---:|---:|
| Cold miss artista | 72/72 | 72/72 |
| Cold miss letra | 72/72 | 72/72 |
| Primer put de artista verificado (hasta dos lecturas) | 6/72 | 10/72 |
| Reintentos de put de artista | 88 | 62 |
| Primer put de letra verificado | 72/72 | 72/72 |
| Reintentos de put de letra | 0 | 0 |
| Población final confirmada artista/letra | 72/72 + 72/72 | 72/72 + 72/72 |
| Hits de artista tras reinicio | 72/72 | 72/72 |
| Hits de letra tras reinicio | 72/72 | 72/72 |
| Hits de letra en RAM sin disco | 72/72 | 72/72 |
| Entradas / bytes de metadatos por proceso seed | 48 / 221.564 | 48 / 221.564 |

Los 221.564 bytes son los archivos de metadatos de este corpus (aprox. 216,37 KiB), no el límite global de disco ni los registros de artwork del fixture, que se conservan aparte; no se descargó ninguna imagen. No hubo misses en las rutas de reinicio o RAM una vez confirmada la población. Los hits no renovaron el contenido textual y todas las respuestas JSON coincidieron exactamente con el corpus esperado.

**Hallazgo:** la primera escritura de fichas de artista tiene una confirmación inmediata baja. `PublicDisk::put` no devuelve estado de admisión; la lectura de verificación también está sujeta a la cola/presupuesto, por lo que los reintentos observados no demuestran por sí solos que la escritura inicial haya sido rechazada. La población final sí quedó completa en todas las rondas. No se oculta este coste: los tiempos de publicación+verificación incluyen reintentos. En una ejecución preliminar **no controlada**, mientras se ejecutaba una compilación de otro proyecto, el seeder antiguo verificó 12 fichas y 12 letras antes de no poder confirmar otra ficha en 3 s; se descartó esa muestra de la tabla controlada y se amplió el seeder local con reintentos acotados. Conviene medir y exponer por separado admisión/escritura/timeout de lectura en una siguiente ola antes de optimizar el actor o relajar sus garantías de privacidad/TTL.

### Latencia local — almacenamiento vs RAM

Cada valor es la mediana de los percentiles de tres procesos independientes, en milisegundos. Los tiempos de ruta incluyen HTTP loopback y validación JSON; cold miss y write+verify usan el helper real. No se midió una consulta upstream por miss.

| Escenario | Baseline p50 | Baseline p95 | Candidato p50 | Candidato p95 |
|---|---:|---:|---:|---:|
| Cold miss — artista | 11,2531 | 13,7840 | 11,4587 | 12,6047 |
| Cold miss — letra | 11,3591 | 13,5287 | 10,8436 | 14,3939 |
| Publicación + verificación artista (incluye reintentos) | 208,5983 | 250,6253 | 205,8179 | 249,7404 |
| Publicación + verificación letra | 37,1934 | 43,6306 | 37,0038 | 42,6463 |
| Ruta artista — hit persistido tras reinicio | 19,9931 | 23,3580 | 19,9147 | 24,5670 |
| Ruta letra — hit persistido tras reinicio | 14,1243 | 16,9482 | 14,1757 | 16,6230 |
| Ruta letra — hit RAM (disco retirado) | 0,2705 | 0,3602 | 0,2392 | 0,3909 |

La ruta de letra en RAM del candidato tiene una mediana **59,3× menor que el mismo hit persistido** (0,2392 frente a 14,1757 ms). El hit persistido evita el upstream tras reinicio; no se puede cuantificar el ahorro de red real sin consultar un proveedor, cosa que este banco no hace. Las diferencias baseline/candidato son pequeñas y Ola 5 no demuestra que la nueva negociación acelere por sí misma el almacenamiento.

### Memoria del fixture

| Fase (MiB) | Baseline private | Candidato private | Baseline WS | Candidato WS |
|---|---:|---:|---:|---:|
| Seed, sin datos | 1,7969 | 1,8047 | 6,6211 | 6,6289 |
| Seed, corpus confirmado | 2,5508 | 2,5938 | 7,8633 | 7,9258 |
| Reinicio, antes de lecturas | 1,8594 | 1,8594 | 7,2656 | 7,2891 |
| Tras 48 lecturas persistidas | 2,5781 | 2,6680 | 9,5586 | 9,6445 |
| Tras repetición RAM | 2,5820 | 2,6680 | 9,5664 | 9,6523 |
| Tras pares HTTP Range | 5,7539 | 5,6719 | 12,5156 | 12,6016 |

Son snapshots de procesos de prueba sin cuenta, catálogos reales ni helpers externos; no representan la RAM del servicio real de producción.

## Warmup: coste total frente a latencia de transición

Cada proceso realiza seis pares por condición y compara pistas sintéticas con idéntica metadata/resolución ya preparada, prefijo frío vs prefijo calentado. Se valida 206 y exactamente 65.536 bytes en la primera solicitud; la precarga realiza una solicitud de 262.144 bytes. `resolveTrackMeta` no invocó el resolvedor upstream en ninguna prueba (contador **0**). Los valores miden el camino HTTP de warmup/prefijo/Range, no una resolución remota en frío.

| Demora upstream simulada | Magnitud (ms) | Baseline p50 | Baseline p95 | Candidato p50 | Candidato p95 |
|---|---|---:|---:|---:|---:|
| 0 ms | Primer 206 frío | 4,7013 | 17,5845 | 4,8254 | 5,0839 |
| 0 ms | POST warmup | 1,4512 | 15,4587 | 1,4965 | 1,9084 |
| 0 ms | Primer 206 ya calentado | 4,2394 | 4,6307 | 4,4605 | 4,9851 |
| 0 ms | POST + primer 206 | 5,8065 | 20,0894 | 6,0277 | 6,3026 |
| 20 ms | Primer 206 frío | 30,8953 | 39,8114 | 31,3084 | 37,2323 |
| 20 ms | POST warmup | 29,5399 | 31,7697 | 29,6425 | 43,0563 |
| 20 ms | Primer 206 ya calentado | 2,3320 | 2,8039 | 2,8454 | 3,4682 |
| 20 ms | POST + primer 206 | 32,1582 | 43,8981 | 32,2771 | 46,4380 |

Invariantes por par (cada condición y versión, sin excepción):

| Fase | Solicitudes upstream | Bytes upstream |
|---|---:|---:|
| Primer 206 frío | 1 | 65.536 |
| POST warmup | 1 | 262.144 |
| Primer 206 tras warmup | **0** | **0** |

Los seis pares de cada condición provocaron 12 solicitudes y 1.966.080 bytes upstream totales. El POST precarga más bytes de los que pide el primer rango frío; puede reutilizarlos en rangos posteriores, no es una reducción de tráfico inicial. Con 20 ms artificiales, el candidato reduce la mediana de la espera del primer 206 **31,3084 → 2,8454 ms (−90,9 %)** si el warmup ya terminó. Pero el coste total de las dos operaciones es **32,2771 ms**, un poco mayor que 31,3084 ms sin precarga. Con upstream de 0 ms, la diferencia en transición es pequeña (4,8254 → 4,4605 ms) y el coste total crece a 6,0277 ms. El beneficio por tanto es **solapar trabajo con la reproducción anterior** y reutilizar el prefijo, no bajar globalmente el coste de streaming. Se mantienen las restricciones de seguridad/admisión de la precarga.

## Gates de cierre Ola 5

| Gate | Resultado |
|---|---|
| Bridge `git diff --check`, `cargo fmt -- --check` | exit 0 |
| Bridge `cargo clippy --all-targets --locked -- -D warnings` | exit 0, 7,64 s |
| Bridge `cargo test --locked` | exit 0, 121 correctas, 0 fallos/ignoradas; 2,58 s de pruebas, 33,61 s total |
| Bridge Release Windows | exit 0; 18.873.856 bytes, hash final arriba |
| Bridge NDK 30/API21 `cargo build --release --locked --target aarch64-linux-android` | exit 0, 62,86 s; ELF AArch64 13.526.296 bytes |
| Host `cargo fmt -p ciacco-core -- --check`, diff scoped | exit 0 |
| Host `cargo clippy -p ciacco-core --locked -- -D warnings` | exit 0, 28,41 s |
| Host `cargo test -p ciacco-core --locked --lib plugins::` | exit 0, 123 correctas, 0 fallos/ignoradas, 506 filtradas; 6,38 s de pruebas, 8,40 s tras precompilación de tests |

En el host se precompilaron pruebas en 96,91 s; la ejecución final se aisló
sin compilaciones concurrentes debido al test histórico de cancelación. Los
dos avisos preexistentes de `vendor/cpal` quedan intactos. Fixture contractual
compartido verificado byte a byte, SHA-256
`1a61acf1c116926dcc8b4c68256410c1a453fe80fa63ec78fbdc3ef34eeb334d`.
ELF final SHA-256
`bf6838dee4307a223ef620930fa699873e231e7c63f6888f607e587d3c8752e4`;
ver [android-build.md](android-build.md), no ejecutado en dispositivo físico.

Revisión independiente sin bloqueantes: el 429 de warmup se aisló del
cooldown foreground. El hook autorizado es solo el worker de prefetch en
`player/mod.rs`, +30/−1, con resto del cambio host en `plugins/`. Diff y
estado de todos los demás archivos del host, Cargo.toml y Cargo.lock iguales
al inicio. Manifest y dependencias bridge intactos. No commit, push ni
worktrees nuevos.
