# Chronicle

Chronicle es una base de datos de series temporales embebida para Go, diseñada para entornos restringidos y de borde (edge). Ofrece almacenamiento columnar comprimido, consultas tipo SQL, retención y reducción de resolución (downsampling) en un formato de un solo archivo.

## Instalación

```bash
go get github.com/chronicle-db/chronicle
```

**Requisitos:** Go 1.24 o posterior (requerido por las dependencias: `modernc.org/sqlite`, `golang.org/x/sys`).

## Primeros pasos

¿Nuevo en Chronicle? Empieza con la **Guía de primeros pasos** para un recorrido de 10 minutos.

## Inicio rápido

```go
package main

import (
	"log"
	"time"

	"github.com/chronicle-db/chronicle"
)

func main() {
	db, err := chronicle.Open("sensors.db", chronicle.Config{
		Storage: chronicle.StorageConfig{
			MaxMemory:         64 * 1024 * 1024,
			PartitionDuration: time.Hour,
			BufferSize:        10_000,
		},
		Retention: chronicle.RetentionConfig{
			RetentionDuration: 7 * 24 * time.Hour,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_ = db.Write(chronicle.Point{
		Metric:    "temperature",
		Tags:      map[string]string{"room": "living"},
		Value:     22.5,
		Timestamp: time.Now().UnixNano(),
	})

	result, err := db.Execute(&chronicle.Query{
		Metric: "temperature",
		Tags:   map[string]string{"room": "living"},
		Start:  time.Now().Add(-time.Hour).UnixNano(),
		End:    time.Now().UnixNano(),
		Aggregation: &chronicle.Aggregation{
			Function: chronicle.AggMean,
			Window:   5 * time.Minute,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	_ = result
}
```

**Salida esperada:** el programa se ejecuta en silencio si todo va bien. Para ver los resultados, sustituye `_ = result` por una instrucción de impresión:

```go
for _, p := range result.Points {
	fmt.Printf("%s  value=%.2f  tags=%v\n",
		time.Unix(0, p.Timestamp).Format(time.RFC3339), p.Value, p.Tags)
}
```

Salida de ejemplo:

```
2025-02-24T22:50:00Z  value=22.50  tags=map[room:living]
```

→ **Guía completa de primeros pasos**: tutorial de 10 minutos que cubre instalación, escritura, consulta, retención y la API HTTP.

> **¿Problemas de compilación?** Consulta la **Guía de resolución de problemas** para errores de CGO, configuración en Apple Silicon y más.

## API principal

Estos son los tipos y funciones esenciales para la mayoría de los casos de uso:

| Símbolo | Propósito |
|---|---|
| `Open(path, config)` | Crear o abrir una base de datos |
| `DB.Write(point)` | Escribir un solo punto |
| `DB.WriteBatch(points)` | Escribir varios puntos |
| `DB.Execute(query)` | Ejecutar una consulta y obtener resultados |
| `DB.Close()` | Cerrar la base de datos |
| `Point` | Un nombre de métrica, un valor float64, una marca de tiempo en nanosegundos y etiquetas |
| `Query` | Métrica, intervalo de tiempo, filtros de etiquetas, agregación |
| `Config` / `DefaultConfig()` | Configuración de la base de datos con valores predeterminados sensatos |
| `ConfigBuilder` | API fluida: `NewConfigBuilder(path).WithRetention(...).Build()` |
| `Result` | Salida de la consulta que contiene los `Points` coincidentes |

Para la superficie completa de la API, consulta la referencia de Go o [`api_stability.go`](api_stability.go).

## Funcionalidades

> Niveles de estabilidad: ✅ Estable — Beta — 🧪 Experimental.
> Consulta «Madurez de la API» para las definiciones.

### Almacenamiento principal ✅

- **Almacenamiento en un solo archivo** con particiones de solo anexado (append-only)
- **Compresión de flotantes Gorilla** y codificación delta de marcas de tiempo
- **Compresión de etiquetas por diccionario** y selección de codificación por columna
- **Recuperación ante fallos basada en WAL** con rotación
- **Backends de almacenamiento intercambiables** (archivo, memoria, S3, por niveles)

### Consulta y análisis

- ✅ **Analizador de consultas tipo SQL** (subconjunto limitado)
- Soporte de un subconjunto de **PromQL** para compatibilidad con Prometheus
- **API GraphQL** con playground interactivo
- **Pronóstico de series temporales** (Holt-Winters, suavizado exponencial, detección de anomalías)
- **Reglas de grabación** para consultas precalculadas
- ✅ **Histogramas nativos** con agrupación exponencial
- ✅ **Políticas de retención**: límites por tiempo y por tamaño
- ✅ **Trabajadores de reducción de resolución** en segundo plano
- **Consultas continuas** (vistas materializadas)
- 🧪 **Asistente de consultas**: lenguaje natural a SQL/PromQL

### Integraciones

- **API HTTP** con protocolo de líneas de Influx y escritura remota de Prometheus
- **Receptor OpenTelemetry** para ingestión de métricas OTLP
- **Plugin de fuente de datos para Grafana** para visualización
- 🧪 **Compilación a WebAssembly** para entornos de navegador/borde
- 🧪 **Panel de administración** para monitorización y exploración
- **Federación de consultas** entre varias instancias
- **Exportación de datos** a formatos CSV, JSON y Parquet

### Funcionalidades empresariales

- ✅ **Cifrado en reposo** con AES-256-GCM
- ✅ **Registro de esquemas** para validación de métricas
- ✅ **Multitenencia** con aislamiento por espacio de nombres
- ✅ **Motor de alertas** con notificaciones por webhook
- ✅ **API de streaming** para suscripciones en tiempo real
- 🧪 **Embeddings vectoriales** para búsqueda semántica/ML
- 🧪 **Perfilado continuo** con correlación de métricas

## Cuándo elegir Chronicle

| Capacidad | Chronicle | InfluxDB | VictoriaMetrics | Prometheus |
|---|---|---|---|---|
| **Despliegue** | Embebido (biblioteca Go) | Servidor independiente | Servidor independiente | Servidor independiente |
| **Entorno objetivo** | Borde / IoT / restringido | Nube / servidor local | Nube / servidor local | Nube / servidor local |
| **Dependencia binaria** | Ninguna (Go puro) | Proceso separado | Proceso separado | Proceso separado |
| **Huella de memoria** | ~10–64 MB configurable | 256 MB+ recomendado | 256 MB+ recomendado | 512 MB+ recomendado |
| **Formato de almacenamiento** | Un solo archivo (respaldado por SQLite) | TSM/TSI personalizado | vmselect personalizado | Bloques TSDB personalizados |
| **Clúster** | Malla embebida / opcional | Solo Enterprise | Integrado | Thanos/Cortex como sidecar |
| **Lenguaje de consulta** | Tipo SQL + subconjunto PromQL | InfluxQL / Flux | MetricsQL | PromQL |
| **Funcionamiento sin conexión** | De primera clase (sincronización de borde) | No diseñado para ello | No diseñado para ello | No diseñado para ello |
| **Caso de uso típico** | Métricas en proceso para apps Go, pasarelas de borde, dispositivos IoT | Plataforma central de métricas | Métricas a gran escala y alta cardinalidad | Monitorización y alertas |

**Elige Chronicle cuando** necesites un almacén de series temporales en proceso que se distribuya como dependencia de Go: sin sidecar, sin demonio, sin salto de red. Destaca en pasarelas de borde de un solo nodo, dispositivos embebidos y herramientas CLI donde ejecutar un servidor no es práctico.

**Elige una TSDB de servidor cuando** necesites paneles multitenant, retención a largo plazo en una flota o un ecosistema de integraciones existente a escala de centro de datos.

## Arquitectura

```
┌──────────────────────────────────────────────────────────────┐
│  Capa de API                                                 │
│  /write  /query  /api/v1/query  /v1/metrics  /stream         │
├──────────────────────────────────────────────────────────────┤
│  Motor principal                                             │
│  Búfer de escritura → Validación de esquema → Flujo          │
│  Motor de consultas (SQL + PromQL) → Gestor de alertas       │
├──────────────────────────────────────────────────────────────┤
│  Gestor de particiones                                       │
│  [Partición 0: t0-t1] [Partición 1: t1-t2] ... [Activa]      │
├──────────────────────────────────────────────────────────────┤
│  Backend de almacenamiento (intercambiable)                  │
│  FileBackend │ MemoryBackend │ S3Backend │ TieredBackend     │
├──────────────────────────────────────────────────────────────┤
│  Segundo plano: recuperación WAL │ Retención │ Reducción     │
│  de resolución │ Compactación                                │
└──────────────────────────────────────────────────────────────┘
```

→ **Guía completa de arquitectura**: recorrido detallado del flujo de datos, el particionado y los backends de almacenamiento.

## Madurez de la API

Chronicle es anterior a la versión 1.0. No todas las funcionalidades tienen el mismo nivel de estabilidad.

| Nivel | Significado | Ejemplos |
|---|---|---|
| **Estable** | Cubierto por versionado semántico. Seguro para producción. | `DB`, `Point`, `Query`, `Open()`, `Write()`, `Execute()`, `Config` |
| **Beta** | Puede cambiar entre versiones menores. | PromQL, API HTTP, plugin de Grafana, replicación |
| **Experimental** | Puede cambiar o eliminarse sin aviso. | Kernel de Jupyter, runtime WASM, TinyML, pruebas ZK |

Consulta [`api_stability.go`](api_stability.go) para la clasificación completa de cada símbolo exportado.

Para una evaluación honesta de la preparación para producción de cada funcionalidad, consulta [`FEATURE_MATURITY.md`](FEATURE_MATURITY.md).

## Configuración

Los campos planos heredados (por ejemplo, `MaxMemory`) siguen siendo compatibles, pero se prefiere la nueva configuración agrupada.

```go
cfg := chronicle.Config{
	Path: "data.db", // Ruta del archivo de base de datos
	Storage: chronicle.StorageConfig{
		MaxMemory:         64 * 1024 * 1024, // Memoria máxima para búferes (64 MB)
		MaxStorageBytes:   0,                // Tamaño máximo de almacenamiento (0 = ilimitado)
		PartitionDuration: time.Hour,        // Intervalo de tiempo por partición
		BufferSize:        10_000,           // Tamaño del búfer de escritura
	},
	Retention: chronicle.RetentionConfig{
		RetentionDuration: 7 * 24 * time.Hour, // Periodo de retención de datos
	},
	Query: chronicle.QueryConfig{
		QueryTimeout: 30 * time.Second,
	},
	HTTP: chronicle.HTTPConfig{
		HTTPEnabled: false, // Activar la API HTTP
		HTTPPort:    8086,  // Puerto HTTP
	},
	StrictSchema: false, // Aplicar validación de esquema
	Encryption: &chronicle.EncryptionConfig{
		Enabled:     false, // Activar el cifrado en reposo
		KeyPassword: "",    // Contraseña para la derivación de clave
	},
}
```

## API HTTP

Cuando `HTTPEnabled: true`, están disponibles los siguientes endpoints:

| Endpoint | Método | Descripción |
|---|---|---|
| `/health` | GET | Comprobación de estado |
| `/write` | POST | Escribir puntos (protocolo de líneas de Influx) |
| `/query` | POST | Ejecutar una consulta tipo SQL |
| `/metrics` | GET | Listar todas las métricas |
| `/api/v1/query` | GET/POST | Consulta instantánea de Prometheus |
| `/api/v1/query_range` | GET/POST | Consulta por intervalo de Prometheus |
| `/api/v1/forecast` | POST | Pronóstico de series temporales |
| `/api/v1/histogram` | GET/POST | Operaciones de histogramas nativos |
| `/v1/metrics` | POST | Ingestión JSON OTLP de OpenTelemetry |
| `/schemas` | GET/POST/DELETE | CRUD del registro de esquemas |
| `/api/v1/alerts` | GET | Obtener alertas activas |
| `/api/v1/rules` | GET/POST | Gestión de reglas de alertas |
| `/stream` | GET | Suscripción de streaming por WebSocket |
| `/graphql` | POST | API GraphQL |
| `/graphql/playground` | GET | Playground interactivo de GraphQL |
| `/admin` | GET | Panel de administración |
| `/prometheus/write` | POST | Escritura remota de Prometheus |

## Estructura del proyecto

Con más de 600 archivos en el paquete raíz, usa el **Mapa de código** para navegar por dominio (núcleo, consultas, almacenamiento, integraciones, etc.).

### Resumen de directorios

```
chronicle/
├── internal/              # Detalles privados de implementación
│   ├── adminui/           # Componentes del panel de administración
│   ├── anomaly/           # Detección y clasificación de anomalías
│   ├── bits/              # Utilidades de E/S a nivel de bits
│   ├── cep/               # Motor de procesamiento de eventos complejos
│   ├── chprotocol/        # Protocolo compatible con ClickHouse
│   ├── cluster/           # Coordinación de clúster y enrutamiento de escritura
│   ├── continuousquery/   # Motor de ejecución de consultas continuas
│   ├── cql/               # Motor de consultas y analizador CQL
│   ├── digitaltwin/       # Sincronización de gemelo digital
│   ├── edgemesh/          # Red de malla de borde (CRDT, mDNS)
│   ├── encoding/          # Códecs de compresión (Gorilla, Delta, Dictionary)
│   ├── gpucompression/    # Compresión acelerada por GPU
│   ├── hardwareaccel/     # Aceleración por hardware (SIMD, FPGA)
│   ├── oteldistro/        # Ayudantes de distribución OpenTelemetry
│   ├── pluginmkt/         # Marketplace y registro de plugins
│   ├── query/             # Análisis y agregación de consultas
│   └── raft/              # Implementación de consenso Raft
├── docs/                  # Documentación
│   ├── ARCHITECTURE.md    # Resumen del diseño del sistema
│   ├── BENCHMARKS.md      # Benchmarks de rendimiento
│   └── adr/               # Registros de decisiones de arquitectura
├── examples/              # Aplicaciones de ejemplo
│   ├── core-only/         # Escritura y consulta mínimas (empieza aquí)
│   ├── simple/            # Escritura y consulta básicas
│   ├── http-server/       # Servidor completo de API HTTP
│   ├── iot-collector/     # Recolección de datos de sensores IoT
│   ├── prometheus-compatible/ # Backend de Prometheus
│   └── analytics-dashboard/   # Pronóstico y alertas
├── .github/               # Configuración de GitHub
│   └── workflows/         # Flujos de trabajo de CI/CD
├── *.go                   # Archivos fuente del paquete principal
├── *_test.go              # Archivos de prueba
└── doc.go                 # Documentación del paquete
```

El paquete principal `chronicle` ofrece la API pública. Los paquetes internos bajo `internal/` contienen detalles de implementación que no deben importarse directamente.

Para un mapa detallado de organización de paquetes y el plan de reestructuración, consulta [`docs/PACKAGES.md`](docs/PACKAGES.md).

## Documentación

- **Primeros pasos**: tutorial de 10 minutos desde la instalación hasta la consulta
- **Referencia de la API principal**: las 10 funciones que necesitas para el 90 % de los casos de uso
- **API estable**: los ~20 tipos de los que deberías depender
- **Madurez de funcionalidades**: evaluación honesta de preparación para producción
- Documentación de la API (pkg.go.dev)
- Referencia de la API HTTP
- Guía de funcionalidades
- Referencia de configuración
- Desarrollo de plugins
- Guía de pruebas
- Resumen de arquitectura
- Benchmarks
- Preguntas frecuentes / Resolución de problemas
- Guía de migración

## Desarrollo

### Pruebas

Elige la velocidad de prueba adecuada para tu flujo de trabajo:

| Comando | Tiempo | Qué ejecuta | Cuándo usarlo |
|---|---|---|---|
| `make test-fast` | ~5 s | Solo paquetes internos | Iteración rápida TDD ⚡ |
| `make check` | ~15 s | `go vet` + pruebas internas | Validación previa al commit ⚡ |
| `make test-short` | ~20 s | Todas las pruebas, modo corto | Ejecución rápida de la suite completa |
| `make quickcheck` | ~25 s | `go vet` + todas las pruebas cortas | Antes de hacer push |
| `make test` | ~60 s | Todas las pruebas + detector de carreras | Confianza de nivel CI |
| `make test-cover` | ~60 s | Todas las pruebas + cobertura HTML | Revisión de cobertura |

```bash
# Ejecutar una sola prueba
go test -run TestMyFeature -count=1 -v

# Ejecutar benchmarks
make bench
```

Consulta [`docs/TESTING.md`](docs/TESTING.md) para escribir pruebas, ayudantes de prueba y consejos de depuración.

Para el flujo de trabajo de desarrollo completo (depuración, perfilado, benchmarking y más), consulta **[`docs/DEVELOPMENT.md`](docs/DEVELOPMENT.md)**.

### Otros comandos

```bash
# Configuración en un comando para nuevos contribuyentes
make quickstart

# Instalar herramientas de desarrollo
make setup

# Ejecutar todas las comprobaciones (lint + pruebas + compilación)
make all

# Ejecutar linters
make lint

# Formatear el código
make fmt

# Ver todos los comandos
make help
```

## Contribuir

Consulta [`CONTRIBUTING.md`](CONTRIBUTING.md) para las directrices y la Guía de incorporación para contribuyentes para un recorrido arquitectónico de 30 minutos. Lee nuestro Código de conducta antes de participar. Para notas de versión e historial de versiones, consulta [`CHANGELOG.md`](CHANGELOG.md).

## Seguridad

Para reportar vulnerabilidades de seguridad, consulta [`SECURITY.md`](SECURITY.md). Chronicle incluye:

- Cifrado en reposo AES-256-GCM (opcional)
- Límites de tamaño del cuerpo de solicitud y limitación de velocidad en los endpoints HTTP
- Límites de tiempo de espera de consulta para prevenir DoS
- Sin uso del paquete `unsafe` en el código principal
- Protección contra recorrido de rutas en los backends de almacenamiento

## Licencia

Apache 2.0: consulta [`LICENSE`](LICENSE) para más detalles.
