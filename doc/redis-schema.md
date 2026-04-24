# Redis schema — book repository

Ejemplo concreto de cómo quedan las claves y hashes en Redis para dos markets
con tres outcomes (assets) cada uno, y 3–4 niveles de bid/ask por asset.

El schema vive en `crates/infrastructure/src/redis_store/keys.rs`; los
escritores viven en `crates/infrastructure/src/redis_store/book_repo.rs`.
El consumer de referencia (lectura) vive en `src_py/`.

## Markets del ejemplo

- **Market A** — `condition_id = 0xAAA`, "NYC high temp on 2026-04-25"
  - Outcomes: *Below 60*, *60-79*, *80+*
- **Market B** — `condition_id = 0xBBB`, "LA rain on 2026-04-26"
  - Outcomes: *0 in*, *0-0.5 in*, *0.5+ in*

Cada outcome tiene su `asset_id` (token CLOB). Seis assets en total.

## Global set de assets activos

Un único key tipo `SET` con todos los `asset_id`s a los que está suscripto el collector:

```
pm:book:v1:active  →  SET {
  "71321", "82194", "93847",    ← assets del Market A
  "10582", "20761", "30904"     ← assets del Market B
}
```

## Hash por asset

Un key `HASH` por cada asset. Cada hash mezcla **metadata** del market
(fields con prefijo `meta:`) y **niveles de libro** (fields con prefijo
`bid:{price}` / `ask:{price}`).

### Market A

```
pm:book:v1:71321  →  HASH {
  meta:market      → "0xAAA"
  meta:outcome     → "Below 60"
  meta:neg_risk    → "false"
  meta:tick_size   → "0.01"
  meta:hash        → "abc123..."
  meta:timestamp   → "1745539200000"
  meta:last_price  → "0.22"
  bid:0.21         → "500"
  bid:0.20         → "1200"
  bid:0.19         → "800"
  ask:0.23         → "400"
  ask:0.24         → "600"
  ask:0.25         → "1000"
  ask:0.26         → "150"
}

pm:book:v1:82194  →  HASH {
  meta:market      → "0xAAA"
  meta:outcome     → "60-79"
  meta:neg_risk    → "false"
  meta:tick_size   → "0.01"
  meta:hash        → "def456..."
  meta:timestamp   → "1745539200000"
  meta:last_price  → "0.55"
  bid:0.54         → "2000"
  bid:0.53         → "1500"
  bid:0.52         → "900"
  ask:0.56         → "1800"
  ask:0.57         → "2200"
  ask:0.58         → "1000"
}

pm:book:v1:93847  →  HASH {
  meta:market      → "0xAAA"
  meta:outcome     → "80+"
  meta:neg_risk    → "false"
  meta:tick_size   → "0.01"
  meta:hash        → "ghi789..."
  meta:timestamp   → "1745539200000"
  meta:last_price  → "0.23"
  bid:0.22         → "700"
  bid:0.21         → "1100"
  bid:0.20         → "500"
  ask:0.24         → "800"
  ask:0.25         → "1200"
}
```

### Market B

```
pm:book:v1:10582  →  HASH {
  meta:market      → "0xBBB"
  meta:outcome     → "0 in"
  meta:neg_risk    → "true"
  meta:tick_size   → "0.01"
  meta:hash        → "jkl012..."
  meta:timestamp   → "1745539200000"
  meta:last_price  → "0.45"
  bid:0.44         → "3000"
  bid:0.43         → "1800"
  bid:0.42         → "1000"
  ask:0.46         → "2500"
  ask:0.47         → "1500"
  ask:0.48         → "700"
}

pm:book:v1:20761  →  HASH {
  meta:market      → "0xBBB"
  meta:outcome     → "0-0.5 in"
  meta:neg_risk    → "true"
  meta:tick_size   → "0.01"
  meta:hash        → "mno345..."
  meta:timestamp   → "1745539200000"
  meta:last_price  → "0.35"
  bid:0.34         → "2000"
  bid:0.33         → "1200"
  bid:0.32         → "600"
  ask:0.36         → "1800"
  ask:0.37         → "900"
}

pm:book:v1:30904  →  HASH {
  meta:market      → "0xBBB"
  meta:outcome     → "0.5+ in"
  meta:neg_risk    → "true"
  meta:tick_size   → "0.01"
  meta:hash        → "pqr678..."
  meta:timestamp   → "1745539200000"
  meta:last_price  → "0.20"
  bid:0.19         → "1500"
  bid:0.18         → "900"
  bid:0.17         → "400"
  ask:0.21         → "1000"
  ask:0.22         → "700"
  ask:0.23         → "300"
}
```

## Delta path (no hay sort)

Cuando llega un `PriceChangeFrame` diciendo "en asset `71321`, bid `0.21`
ahora tiene size `300`", el código hace **un solo comando**:

```
HSET pm:book:v1:71321 bid:0.21 300
```

Si el size llega en `0`, se usa `HDEL` para borrar el field. No se re-ordena
nada, no se lee nada antes — es un write atómico y O(1).

Ver invariante en `CLAUDE.md`: *"Writes store price-keyed fields unsorted;
sorting is the reader's responsibility."*

## Read path (sí ordena)

La lectura vive fuera de Rust — ver [`src_py/`](../src_py/README.md) como
consumer de referencia. El contrato:

1. Enumerar assets activos con `SMEMBERS pm:book:v1:active`.
2. Para cada asset, `HGETALL pm:book:v1:{asset_id}` y clasificar cada field
   por prefijo:
   - `bid:X` → nivel de bid
   - `ask:X` → nivel de ask
   - `meta:X` → metadata
3. Ordenar en memoria: bids descendente (mejor oferta de compra arriba),
   asks ascendente (mejor oferta de venta arriba).

## Notas

- **Normalización de precios**: `field_bid`/`field_ask` llaman a
  `price.normalize()` antes de formatear, así `dec!(0.540)` y `dec!(0.54)`
  colapsan al mismo field `bid:0.54`. Garantiza el test
  `field_name_normalization`.
- **`meta:tick_size`**: explica la granularidad de los precios del market.
  Con tick `0.01` todos los niveles están en centésimas; si cambiara a
  `0.001` aparecerían precios como `bid:0.541`. **Redis es la única fuente
  de verdad** del tick: se escribe una vez por discovery desde el `/book`
  de CLOB (`upsert_snapshot`) y se actualiza sólo vía
  `WsEvent::TickSizeChange` → `apply_tick_size_change`. Los full-book
  frames del WebSocket usan `replace_book_levels`, que **no toca**
  `meta:tick_size`.
- **`meta:neg_risk`**: flag informativo que el `order-api` usa al enrutar
  órdenes (markets negative-risk tienen lógica propia de settlement).
- **Prefijo versionado (`pm:book:v1:`)**: si hace falta romper compatibilidad
  del schema, se sube a `v2` sin pisar los datos viejos.

## Example Python consumer

Ver [`src_py/`](../src_py/README.md) — script de referencia que enumera
`pm:book:v1:active`, reconstruye cada order book (sorteando en lectura),
agrupa por `condition_id`, y lo imprime. Útil como punto de partida para
integraciones Python desde afuera del stack Rust.
