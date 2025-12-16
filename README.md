# IBM MQ Monitoring & Metrics Exporter

A production-ready Python application for monitoring IBM MQ environments. Reads statistics, accounting data, and queue status information, exporting metrics in Prometheus format for comprehensive observability.

## Table of Contents

- [Overview](#overview)
- [How It Works](#how-it-works)
- [Key Features](#key-features)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage Guide](#usage-guide)
- [Extending the Application](#extending-the-application)
- [Project Structure](#project-structure)
- [Testing](#testing)
- [License](#license)

## Overview

This tool provides comprehensive IBM MQ monitoring capabilities including:
- Statistics and accounting message processing
- Real-time queue status monitoring
- Application and connection tracking
- Multi-format metric export (Prometheus, JSON, CSV)

## How It Works

### Architecture Overview

The application follows a modular pipeline architecture:

```
IBM MQ Queues → PCF Parser → Data Extractor → Metrics Exporter → Output
```

#### 1. Data Collection Layer

**Statistics and Accounting Messages**
- Connects to IBM MQ using pymqi library
- Reads PCF (Programmable Command Format) messages from:
  - `SYSTEM.ADMIN.STATISTICS.QUEUE`
  - `SYSTEM.ADMIN.ACCOUNTING.QUEUE`
- Parses binary PCF message format into structured data

**Queue Status Queries**
- Executes `MQCMD_INQUIRE_Q_STATUS` PCF commands
- Queries both general queue status (depth, handles) and handle-level information (application, user)
- Retrieves 12 queue status parameters including timestamps

#### 2. Data Processing Layer

**PCF Parser (`pcf_parser.py`)**
- Parses PCF message headers and parameters
- Extracts queue operations (PUT/GET counts)
- Identifies connection information
- Handles message corruption detection

**Queue Status Extractor (`dis_ql_status.py`)**
- Extracts queue status attributes from PCF responses
- Normalizes data types (bytes to strings, integers)
- Combines date/time fields into Unix timestamps
- Produces structured dictionaries with queue metrics

#### 3. Metrics Generation Layer

**Prometheus Exporter (`prometheus_exporter.py`)**
- Aggregates metrics from multiple sources
- Generates Prometheus exposition format
- Creates metric labels (queue, application, user, channel)
- Produces time-series compatible output

**CSV Writer (`dis_ql_status.py`)**
- Writes queue status data to CSV files
- Includes timestamps, queue names, and all status attributes
- Supports append mode for continuous monitoring

#### 4. Data Flow Example

```
1. Application starts and connects to queue manager
2. Reads statistics message from SYSTEM.ADMIN.STATISTICS.QUEUE
3. PCF Parser converts binary message to structured data
4. Extractor identifies queue operations and applications
5. Prometheus Exporter generates metrics with labels
6. Output written in Prometheus format:
   ibmmq_queue_depth_current{queue="APP.QUEUE",queue_manager="QM1"} 42
```

## Key Features

### Monitoring Capabilities
- **Queue Status Monitoring**: Real-time queue depth, open handles, last PUT/GET timestamps
- **Statistics Collection**: MQ statistics from SYSTEM.ADMIN.STATISTICS.QUEUE
- **Accounting Data**: Application and connection tracking from SYSTEM.ADMIN.ACCOUNTING.QUEUE
- **Application Discovery**: Extracts application names and user identifiers
- **Connection Tracking**: Identifies channels, connections, and client information

### Export Formats
- **Prometheus**: Native Prometheus exposition format for metrics scraping
- **JSON**: Structured data for further processing
- **CSV**: Queue status data in comma-separated format
- **Time Series**: Compatible with various time-series databases

### Architecture
- **Modular Design**: Separate modules for parsing, extraction, and export
- **Extensible**: Easy to add new metric types or export formats
- **Generic Implementation**: Reusable components not tied to specific use cases
- **Production Ready**: Comprehensive error handling and logging

## Prerequisites

- IBM MQ Client libraries installed
- Python 3.7 or higher
- Access to IBM MQ Queue Manager
- Appropriate permissions to read statistics and accounting queues
- Network connectivity to MQ queue manager

## Installation

```bash
# Clone the repository
git clone https://github.com/yourusername/ibm-mq-statnacct.git
cd ibm-mq-statnacct

# Install dependencies
pip install -r requirements.txt

# Verify installation
python -c "import pymqi; print('pymqi installed successfully')"
```

## Configuration

Edit `src/config.py` to configure your IBM MQ connection:

```python
MQ_CONFIG = {
    'queue_manager': 'MQQM1',           # Queue manager name
    'channel': 'APP1.SVRCONN',          # Server connection channel
    'host': 'localhost',                # Queue manager host
    'port': '5200',                     # Listener port
    'user': 'mquser',                   # Optional: MQ user
    'password': 'password'              # Optional: MQ password
}

QUEUE_CONFIG = {
    'statistics_queue': 'SYSTEM.ADMIN.STATISTICS.QUEUE',
    'accounting_queue': 'SYSTEM.ADMIN.ACCOUNTING.QUEUE'
}
```

## Usage Guide

### Basic Usage

#### 1. Statistics and Accounting Collection

```bash
# Generate Prometheus metrics
python main.py --format prometheus

# Save to file
python main.py --format prometheus --output-file metrics.txt

# JSON format
python main.py --format json

# Continuous monitoring (every 30 seconds)
python main.py --continuous --interval 30 --format prometheus
```

#### 2. Queue Status Monitoring

Run the example script to monitor all local queues:

```bash
python examples_queue_status.py
```

This will:
1. Connect to the queue manager
2. Discover all local queues
3. Retrieve status for each queue
4. Export metrics to `queue_status_metrics.txt`
5. Save data to `queue_status_data.csv`

#### 3. Programmatic Usage

```python
from src.dis_ql_status import (
    QueueStatusExtractor,
    QueueStatusTimeSeriesPublisher,
    QueueStatusCSVWriter
)

# Initialize components
extractor = QueueStatusExtractor()
publisher = QueueStatusTimeSeriesPublisher()
csv_writer = QueueStatusCSVWriter()

# Extract queue status from PCF messages
queue_data = extractor.extract_queue_status(pcf_message)

# Publish to time series format
metrics = publisher.publish_queue_status(queue_data, queue_manager='MQQM1')

# Write to CSV
csv_writer.write_queue_status('output.csv', queue_data)
```

### Advanced Usage

#### Custom Metric Collection

```python
from src.prometheus_exporter import PrometheusMetricsExporter

exporter = PrometheusMetricsExporter()

# Add custom metrics
exporter._add_metric('custom_metric_name', 100, {
    'label1': 'value1',
    'label2': 'value2'
})

# Export to Prometheus format
output = exporter.export_prometheus_format()
```

#### Queue Status with Filtering

```python
import pymqi
from src.dis_ql_status import extract_and_publish_queue_status

# Connect to queue manager
qmgr = pymqi.QueueManager(None)
qmgr.connect_with_options(b'MQQM1', cd)

# Query specific queue pattern
pcf = pymqi.PCFExecute(qmgr)
responses = pcf.MQCMD_INQUIRE_Q_STATUS({
    pymqi.CMQC.MQCA_Q_NAME: b'APP.*',  # Only APP.* queues
    pymqi.CMQCFC.MQIACF_Q_STATUS_TYPE: pymqi.CMQCFC.MQIACF_Q_STATUS
})

# Process and export
data, metrics = extract_and_publish_queue_status(
    responses,
    queue_manager='MQQM1',
    csv_output='app_queues.csv'
)
```

## Extending the Application

### Adding New Metric Types

#### Step 1: Define the Metric

Edit `src/prometheus_exporter.py` to add metric definition:

```python
self.help_text = {
    # Existing metrics...
    "your_new_metric": "Description of your metric",
}

self.metric_types = {
    # Existing metrics...
    "your_new_metric": "gauge",  # or "counter"
}
```

#### Step 2: Extract the Data

In the appropriate processor method, extract your metric:

```python
def _process_your_data(self, data, queue_manager):
    for item in data:
        metric_value = item.get('your_field')
        self._add_metric("your_new_metric", metric_value, {
            "queue": item['queue_name'],
            "queue_manager": queue_manager
        })
```

#### Step 3: Call the Processor

In `process_mq_data()` or `process_queue_status_data()`:

```python
self._process_your_data(data, queue_manager)
```

### Adding New Export Formats

#### Create a New Exporter Class

```python
# src/influxdb_exporter.py
class InfluxDBExporter:
    def __init__(self):
        self.metrics = {}
    
    def export_influxdb_format(self, data, measurement='ibmmq'):
        """Convert metrics to InfluxDB line protocol"""
        lines = []
        for item in data:
            tags = f"queue={item['queue_name']},qmgr={item['queue_manager']}"
            fields = f"depth={item['current_q_depth']}"
            timestamp = int(item['timestamp'].timestamp() * 1e9)
            lines.append(f"{measurement},{tags} {fields} {timestamp}")
        return '\n'.join(lines)
```

#### Integrate into Main

```python
# main.py
if args.format == 'influxdb':
    from src.influxdb_exporter import InfluxDBExporter
    exporter = InfluxDBExporter()
    output = exporter.export_influxdb_format(data)
```

### Adding New PCF Parameters

#### Step 1: Add Constants

Edit `src/mq_constants.py`:

```python
# Your new parameter ID
MQIA_YOUR_PARAMETER = 9999

# Add to parameter name mapping
PARAMETER_NAMES = {
    # Existing mappings...
    9999: 'MQIA_YOUR_PARAMETER',
}
```

#### Step 2: Update Extractor

Edit `src/dis_ql_status.py` to extract the new parameter:

```python
def extract_queue_status(self, pcf_message):
    # Existing extractions...
    
    # Add your new parameter
    queue_status['your_parameter'] = self._normalize_value(
        self._find_parameter(pcf_message, 'MQIA_YOUR_PARAMETER')
    )
    
    return queue_status
```

#### Step 3: Update CSV Writer

Add the new field to CSV output:

```python
QUEUE_STATUS_FIELDS = [
    # Existing fields...
    'your_parameter',
]
```

### Creating Custom Analyzers

```python
# src/custom_analyzer.py
class QueueHealthAnalyzer:
    def __init__(self, threshold_depth=1000):
        self.threshold_depth = threshold_depth
    
    def analyze_queue_health(self, queue_data):
        """Analyze queue health and generate alerts"""
        alerts = []
        
        for queue in queue_data:
            if queue['current_q_depth'] > self.threshold_depth:
                alerts.append({
                    'queue': queue['queue_name'],
                    'severity': 'warning',
                    'message': f"Queue depth {queue['current_q_depth']} exceeds threshold"
                })
        
        return alerts

# Usage
analyzer = QueueHealthAnalyzer(threshold_depth=500)
alerts = analyzer.analyze_queue_health(extracted_data)
```

## Project Structure

```
ibm-mq-statnacct/
├── src/                              # Core source modules
│   ├── mq_stats_reader.py           # Statistics/accounting reader
│   ├── dis_ql_status.py             # Queue status extraction
│   ├── pcf_parser.py                # PCF message parser
│   ├── prometheus_exporter.py       # Prometheus metrics generator
│   ├── enhanced_pcf_extractor.py    # Enhanced PCF extraction
│   ├── mq_constants.py              # IBM MQ constants
│   ├── config.py                    # Configuration
│   └── __init__.py
├── tests/                            # Test suite (pytest)
│   ├── test_queue_status.py         # Queue status tests (37 tests)
│   ├── test_prometheus_queue_status.py  # Prometheus export tests (16 tests)
│   ├── test_pcf_parser.py           # PCF parser tests (21 tests)
│   ├── test_core_functionality.py   # Core functionality tests (20 tests)
│   ├── test_prometheus_integration.py   # Integration tests (9 tests)
│   ├── test_config.py               # Configuration tests (11 tests)
│   └── conftest.py                  # Test fixtures
├── examples_queue_status.py          # Example: Queue status monitoring
├── main.py                           # CLI entry point
├── requirements.txt                  # Dependencies
├── pytest.ini                        # Pytest configuration
├── QUEUE_STATISTICS_INFO.md          # Queue statistics documentation
└── README.md                         # This file
```

### Module Descriptions

**mq_stats_reader.py**: Connects to IBM MQ, reads statistics and accounting messages, orchestrates data collection.

**dis_ql_status.py**: Extracts queue status information from PCF responses. Contains QueueStatusExtractor, QueueStatusTimeSeriesPublisher, and QueueStatusCSVWriter classes.

**pcf_parser.py**: Parses PCF (Programmable Command Format) binary messages. Handles message headers, parameters, and data extraction.

**prometheus_exporter.py**: Generates Prometheus exposition format metrics. Aggregates data from multiple sources and produces labeled time-series metrics.

**mq_constants.py**: IBM MQ constant definitions. Maps parameter IDs to names for PCF message parsing.

**config.py**: Configuration management. Defines connection parameters, queue names, and application settings.

## Testing

### Running Tests

```bash
# Run all tests
pytest tests/

# Run specific test file
pytest tests/test_queue_status.py

# Run with coverage
pytest tests/ --cov=src --cov-report=html

# Run with verbose output
pytest tests/ -v

# Run only tests matching pattern
pytest tests/ -k "queue_status"
```

### Test Coverage

- **Queue Status Tests**: 37 tests covering extraction, publishing, and CSV writing
- **Prometheus Tests**: 16 tests for metrics generation and export
- **PCF Parser Tests**: 21 tests for message parsing and parameter extraction
- **Integration Tests**: 9 tests for end-to-end workflows
- **Total**: 105 tests passing, 4 skipped

### Writing New Tests

```python
# tests/test_your_feature.py
import pytest
from src.your_module import YourClass

def test_your_feature():
    """Test your new feature"""
    obj = YourClass()
    result = obj.your_method()
    assert result == expected_value

def test_edge_case():
    """Test edge case"""
    obj = YourClass()
    with pytest.raises(ValueError):
        obj.your_method(invalid_input)
```

## License

MIT License

Copyright (c) 2025 Atul Kumar

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## Support

For issues, questions, or contributions, please open an issue on GitHub.

## Author

Atul Kumar - December 2025
