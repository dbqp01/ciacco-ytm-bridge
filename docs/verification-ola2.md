# Ola 2 — verificación de rendimiento Release

## Método y límites

- Referencia: `b8c4ede` (`main`). Candidato: árbol local integrado de Ola 2, sin publicar.
- Máquina de prueba: Windows x86_64 GNU, Intel Core i5-12450HX (8 núcleos / 12 procesadores lógicos), `rustc 1.99.1`. Mismo equipo y sesión. Se alterna el orden A/B para reducir variaciones térmicas y de carga; no se ha simulado un perfil musical real.
- Dos instrumentos separados: el ejecutable **de producción** compilado con `cargo build --release --locked` para tamaño en disco, y `bench/windows-release.ps1` con el mismo módulo privado de prueba Release insertado en copias temporales para RAM y latencia. El banco no habilita ningún endpoint nuevo ni modifica el binario distribuido. Desactiva BotGuard, no consulta proveedores ni credenciales y genera los datos de prueba en memoria. Se retira el ajuste de strip solo en la copia temporal del manifiesto para aislar su efecto en tamaño y reutilizar dependencias válidas.
- Home/Search: publicación/lectura de respuesta precargada y serialización, **no** latencia de Internet o HTTP de ruta real. Enriquecimiento: 256 detalles precargados; las llamadas frías a un proveedor quedan fuera del banco. Artwork: 48 buffers independientes de 1 MiB. Range: bytes sintéticos por HTTP local, equivalencia exacta de contenido/número de solicitudes.
- `PrivateUsage`/working set provienen de `GetProcessMemoryInfo`, dentro de los procesos instrumentados. No equivalen al consumo del servicio completo con cuenta, helpers y catálogos reales. Los tiempos `p50`/`p95` son percentiles por proceso; se compara la mediana entre repeticiones independientes.

Comando reproducible:

```powershell
.\bench\windows-release.ps1 -Baseline b8c4ede -Repetitions 3 -WorkerTrial
```

## Tamaño de ejecutable (medido directamente)

La referencia exacta `b8c4ede` mide **26.902.544 bytes**, SHA-256 `327747042c419a2a58764829db8a5b4d908c7e1c919fd6a473305e2c902bcad4`. Una copia temporal del mismo binario, tras `strip --strip-all`, mide **18.451.968 bytes** (−8.450.576 bytes; −31,41 %). `objdump -h` confirma los mismos tamaños de las secciones PE, incluidas código, datos y unwind (`.pdata`/`.xdata`); la reducción elimina símbolos innecesarios de distribución, no código o calidad. Se introdujo `strip = "symbols"` en Release, con retorno a símbolos para diagnósticos mediante `CARGO_PROFILE_RELEASE_STRIP=none`.

El candidato completo se reconstruyó con `cargo build --release --locked` (**exit 0**, 181,0818 s de reloj, tras recompilar dependencias por el cambio de perfil). Mide **18.520.576 bytes** (17,6626 MiB), SHA-256 `fe3d07013d5af6c1066283f93c8c422294a9fc271f866ac4142c139fa6cdb365`. Contra el baseline de producción: **−8.381.968 bytes (−31,1568 %)**. `objdump` confirma que `.pdata`, `.xdata` y `.reloc` siguen presentes. El candidato contiene las correcciones de Ola 2; no es exactamente el baseline al que solo se quitó la tabla de símbolos. No se inició el servicio de producción ni se hizo tráfico externo con este binario.

El ahorro en disco no implica la misma reducción en memoria privada o working set; se mide por separado.

## Resultado sintético A/B (3 pares por configuración)

Los dos fixtures finales enlazaron en 49,47 s (baseline) y 49,56 s (candidato), reutilizando dependencias. Se comprobó tras medir que los siete archivos de `src` distintos de `main.rs` y `Cargo.lock` de la copia candidata tenían exactamente los mismos SHA-256 que el árbol integrado; `main.rs` coincide byte por byte después de aplicar únicamente las dos inserciones del fixture (constructor privado aislado y módulo de prueba). **12/12 procesos terminaron correctamente**: tres pares con 12 workers (configuración normal) y tres pares con 4 workers (experimento). El orden de variantes y el orden de configuración alternaron en cada ronda. Se indican medianas de los tres procesos por columna.

Datos íntegros verificables, exclusivamente magnitudes sintéticas y etiquetas de variante/ronda: [verification-ola2-data.json](verification-ola2-data.json).

| Escenario / magnitud | Baseline 12 workers | Candidato 12 workers | Delta | Baseline 4 workers | Candidato 4 workers |
|---|---:|---:|---:|---:|---:|
| Reposo private (MiB) | 1,8398 | 1,8086 | −0,0312 | 1,3984 | 1,4141 |
| Reposo WS (MiB) | 7,0234 | 6,9180 | −0,1054 | 6,7969 | 6,7266 |
| Catálogo private (MiB) | 3,2109 | 3,0586 | −0,1523 | 2,9727 | 2,9336 |
| Catálogo WS (MiB) | 8,6250 | 8,4492 | −0,1758 | 8,5078 | 8,3789 |
| Artwork private (MiB) | 35,4141 | 35,2539 | −0,1602 | 35,1680 | 35,1289 |
| Artwork WS (MiB) | 40,7734 | 40,5820 | −0,1914 | 40,6484 | 40,5117 |
| Range private (MiB) | 40,3008 | 39,1602 | −1,1406 | 39,5781 | 38,7656 |
| Range WS (MiB) | 45,7227 | 45,0938 | −0,6289 | 45,0898 | 44,8125 |
| Home primera publicación + JSON (ms) | 0,2274 | 0,2229 | −0,0045 | 0,2432 | 0,2230 |
| Home lectura + JSON p50 (ms) | 0,0925 | 0,0933 | +0,0008 | 0,0981 | 0,0980 |
| Home lectura + JSON p95 (ms) | 0,1457 | 0,1588 | +0,0131 | 0,1454 | 0,1412 |
| Search primera publicación + JSON (ms) | 0,3279 | 0,3265 | −0,0014 | 0,3273 | 0,3512 |
| Search lectura + JSON p50 (ms) | 0,1588 | 0,1563 | −0,0025 | 0,1581 | 0,1653 |
| Search lectura + JSON p95 (ms) | 0,1939 | 0,2733 | +0,0794 | 0,2160 | 0,2182 |
| Enriquecer 256 filas, primera vez (ms) | 0,6665 | 0,6632 | −0,0033 | 0,6719 | 0,6306 |
| Enriquecer 256 filas, p50 (ms) | 0,4788 | 0,4860 | +0,0072 | 0,4831 | 0,4587 |
| Enriquecer 256 filas, p95 (ms) | 0,6438 | 0,6316 | −0,0122 | 0,6061 | 0,5979 |
| Llenar caché 48×1 MiB (ms) | 13,7962 | 13,5306 | −0,2656 | 12,4516 | 12,6770 |
| Artwork hit p50 (ms) | 0,0003 | 0,0003 | 0 | 0,0003 | 0,0003 |
| Range primera tanda 8×64 KiB (ms) | 2,8938 | 2,5214 | −0,3724 | 3,4171 | 2,8642 |
| Range prefijo, tanda caliente 8× p50 (ms) | 0,2979 | 0,3729 | +0,0750 | 0,3237 | 0,3670 |
| Range prefijo, tanda caliente 8× p95 (ms) | 0,4779 | 0,5192 | +0,0413 | 0,4585 | 0,5629 |
| Range seek fuera de prefijo, 8× p50 (ms) | 0,8676 | 1,1138 | +0,2462 | 0,9252 | 1,1132 |
| Range seek fuera de prefijo, 8× p95 (ms) | 1,9765 | 1,4362 | −0,5403 | 2,1286 | 1,5892 |

Filas por ronda con 12 workers (valores exactos, sin selección de muestras):

| Par | Private reposo B/A (bytes) | Private Range B/A (bytes) | Seek 8× p50 B/A (ms) |
|---|---:|---:|---:|
| 1 | 1.941.504 / 1.929.216 | 42.258.432 / 40.501.248 | 1,0127 / 1,1473 |
| 2 | 1.929.216 / 1.888.256 | 42.266.624 / 41.549.824 | 0,8344 / 1,1138 |
| 3 | 1.892.352 / 1.896.448 | 42.110.976 / 41.062.400 | 0,8676 / 1,0259 |

**Invariantes de los 12 procesos:** Home 27.243 bytes serializados; Search 47.676 bytes; Artwork exactamente 32 entradas / 33.554.432 bytes retenidos; 8 lectores fríos del mismo prefijo provocan una sola solicitud upstream; 201 solicitudes upstream totales tras 200 seeks independientes. Todos los bytes Range coinciden con el patrón sintético esperado.

### Interpretación y decisiones

- No se demuestra una aceleración general de Home/Search/enriquecimiento. Las medianas son muy parecidas; Search p95 aumenta 0,0794 ms en este banco local. Ni las variaciones submilisegundo ni el tamaño de estas respuestas permiten predecir la primera consulta en Internet.
- Range prueba invariantes de coherencia y concurrencia. La tanda fría y p95 de seeks mejoran en esta muestra, pero p50 de seek **sube en los tres pares** (+0,2462 ms mediana por tanda de ocho) y también sube p50 del prefijo caliente. La mejora de esta ola es robustez/contención ante fallos, no una victoria de throughput general. No se midió audio audible.
- La memoria privada al acabar Range disminuye en los tres pares (−1,1406 MiB mediana de estados); reposo, catálogo y artwork cambian poco. El techo de artwork ya era 32 MiB en `b8c4ede` y se conserva sin recortar calidad.
- Limitar Tokio a 4 workers ahorra aproximadamente 0,3945 MiB de private y 0,1914 MiB de WS en reposo del candidato; no demuestra ganancia consistente de los tiempos fríos, cacheados y de seeks. Se conserva la selección adaptativa por defecto. Tokio ya permite elegir `TOKIO_WORKER_THREADS` externamente; no se impone un límite que perjudique a máquinas de alto paralelismo.
- La auditoría Cargo confirma que reqwest/RustyPipe ya desactivan sus features por defecto y seleccionan Rustls; `userdata` se usa en integraciones. `tokio/full` habilita `parking_lot`, que el runtime utiliza para sincronización, y `io-std`; no se reducen features por una ganancia solamente hipotética y no se actualizan versiones. `httpdate` se declara directa para Retry-After HTTP-date; ya existía `1.0.3` en el lock de Hyper.

## Gates de cierre y revisión independiente

| Comprobación | Resultado |
|---|---|
| `git diff --check` / `cargo fmt -- --check` | éxito (0) |
| `cargo clippy --all-targets --locked -- -D warnings` (Windows) | éxito (0), 8,56 s |
| `cargo test --locked` | éxito (0), 102 correctas, 0 fallos, 0 ignoradas (0,56 s de tests; 39,21 s total) |
| `cargo clippy --locked --target aarch64-linux-android -- -D warnings` | éxito (0), 15,72 s |
| `cargo clippy --locked --target x86_64-linux-android -- -D warnings` | éxito (0), 9,06 s |
| `rustfmt --edition 2021 --check bench/ola2_fixture.rs` | éxito (0) |

Android se comprobó con NDK 28.2 y API 21, LLVM/libclang y los targets Rust
instalados. No equivale a un ejecutable enlazado, un APK ni una prueba en
Android TV. Linux/macOS se auditaron en código, no se compilaron en este PC.

El revisor independiente identificó evicción de pistas activas, pérdida de
fallos en el fallback de Home, origen de credenciales no estricto, aislamiento
de temporales/helpers y documentación de Retry-After obsoleta. Se resolvieron
antes de medir el candidato y ejecutar los gates. La revisión final no reportó
bloqueantes. Las pruebas no conectan a proveedores reales. No se cambió el
repositorio de Ciacco; solo se auditó su contrato.
