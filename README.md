# InfluxDB Migration Tool - v1 to v2

Strumento di migrazione parallela da InfluxDB v1 a InfluxDB v2 con sistema di checkpoint robusto per gestire interruzioni e ripristino automatico.

## Caratteristiche Principali

- **🚀 Migrazione Parallela**: Utilizza multiprocessing per migrazioni ad alte performance
- **💾 Sistema Checkpoint Avanzato**: File checkpoint separati per worker con consolidamento finale
- **🔄 Recovery Intelligente**: Riprende automaticamente da dove si era interrotto
- **🛠️ Interfaccia CLI Completa**: Parametri flessibili da riga di comando
- **🔍 Test Connessioni**: Verifica connettività prima della migrazione
- **📊 Logging Dettagliato**: Tracciatura completa di tutte le operazioni
- **⚙️ Configurazione Flessibile**: File JSON con override da CLI

## Utilizzo

### Test delle Connessioni
```bash
# Verifica connettività a entrambi i database
python app.py --test-connection
```

### Migrazione Base
```bash
# Migra un intervallo temporale specifico
python app.py --start_time "2019-08-16T00:00:00Z" --end_time "2019-08-18T00:00:00Z"
```

### Migrazione con Opzioni Avanzate
```bash
# Con chunk personalizzati e config specifica
python app.py \
  --start_time "2019-08-16T00:00:00Z" \
  --end_time "2019-08-20T00:00:00Z" \
  --chunk-hours 12 \
  --config production.json
```

### Gestione Checkpoint
```bash
# Reset checkpoint per ricominciare da zero
python app.py --reset-checkpoint --start_time "2019-08-16T00:00:00Z" --end_time "2019-08-18T00:00:00Z"
```

### Aiuto Completo
```bash
python app.py --help
```

## Architettura del Sistema

### Componenti Principali

- **`app.py`**: Entry point con CLI e orchestrazione generale
- **`Worker`**: Coordinatore principale della migrazione
- **`MultiprocessMigrator`**: Gestione processi paralleli
- **`InfluxMigrator`**: Core della migrazione dati
- **`MigrationCheckpoint`**: Sistema checkpoint per worker
- **`CheckpointConsolidator`**: Consolidamento finale checkpoint

### Monitoraggio con Cron
```bash
# Crontab per migrazione automatica
0 2 * * * cd /opt/influx-migration && python app.py --config prod.json --start_time "2024-01-01T00:00:00Z" --end_time "2024-12-31T23:59:59Z" >> /var/log/migration.log 2>&1
```

## Troubleshooting

### Problemi Comuni

**❌ Errore connessione:**
```bash
python app.py --test-connection
# Verifica configurazione e connettività
```

**❌ Performance lente:**
```bash
# Riduci batch size e aumenta delay
--chunk-hours 6
```

**❌ Memoria insufficiente:**
```bash
# Configura batch più piccoli
"query_chunk_size": 1000,
"write_batch_size": 500
```

**❌ Worker bloccati:**
```bash
# Reset e riavvio
python app.py --reset-checkpoint --start_time "..." --end_time "..."
```
