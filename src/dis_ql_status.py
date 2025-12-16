"""
IBM MQ Queue Status Extractor and Publisher

This module provides functionality to extract queue status information from IBM MQ
MQCMD_INQUIRE_Q_STATUS responses and publish the data to:
1. Time series database matrix (for Prometheus export)
2. CSV file (for historical analysis)

Extracted Parameters:
- MQCA_Q_NAME: Queue name
- MQCACF_LAST_GET_DATE: Date of last message destructively read
- MQCACF_LAST_GET_TIME: Time of last message destructively read
- MQCACF_LAST_PUT_DATE: Date of last message successfully put
- MQCACF_LAST_PUT_TIME: Time of last message successfully put
- MQIA_CURRENT_Q_DEPTH: Current number of messages on queue
- MQIA_OPEN_INPUT_COUNT: Number of handles open for input
- MQIA_OPEN_OUTPUT_COUNT: Number of handles open for output
- MQCACF_APPL_TAG: Application tag
- MQCACH_CONNECTION_NAME: Connection name of channel with queue open
- MQCACH_CHANNEL_NAME: Name of channel with queue open
- MQCACF_USER_IDENTIFIER: User name of application that opened queue

Author: Atul Kumar
Date: December 2025
"""

import csv
import logging
from datetime import datetime, timezone
from typing import Dict, List, Any, Optional, Tuple
from pathlib import Path
import json

try:
    from . import mq_constants as mqc
except ImportError:
    # Direct import when running as script
    import mq_constants as mqc


class QueueStatusExtractor:
    """Extract and process queue status data from MQ responses"""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        """Initialize the queue status extractor"""
        self.logger = logger or logging.getLogger(__name__)
        
        # Map parameter names to field names for clarity
        self.status_params = {
            'MQCA_Q_NAME': 'queue_name',
            'MQCACF_LAST_GET_DATE': 'last_get_date',
            'MQCACF_LAST_GET_TIME': 'last_get_time',
            'MQCACF_LAST_PUT_DATE': 'last_put_date',
            'MQCACF_LAST_PUT_TIME': 'last_put_time',
            'MQIA_CURRENT_Q_DEPTH': 'current_q_depth',
            'MQIA_OPEN_INPUT_COUNT': 'open_input_count',
            'MQIA_OPEN_OUTPUT_COUNT': 'open_output_count',
            'MQCACF_APPL_TAG': 'application_tag',
            'MQCACH_CONNECTION_NAME': 'connection_name',
            'MQCACH_CHANNEL_NAME': 'channel_name',
            'MQCACF_USER_IDENTIFIER': 'user_identifier',
        }
        
    def extract_queue_status(self, pcf_message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Extract queue status information from a PCF message
        
        Args:
            pcf_message: Dictionary containing parsed PCF message with parameters
            
        Returns:
            Dictionary with extracted queue status information, or None if unable to extract
        """
        try:
            status_data = {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'extraction_method': 'queue_status',
            }
            
            parameters = pcf_message.get('parameters', [])
            
            # Handle both list and dict parameter formats
            if isinstance(parameters, dict):
                params_to_process = parameters.items()
            elif isinstance(parameters, list):
                params_to_process = [(p.get('parameter_name'), p.get('value')) for p in parameters]
            else:
                self.logger.warning("Unexpected parameters format in PCF message")
                return None
            
            # Extract relevant parameters
            found_any = False
            for param_name, value in params_to_process:
                if param_name in self.status_params:
                    field_name = self.status_params[param_name]
                    status_data[field_name] = self._normalize_value(value, param_name)
                    found_any = True
            
            # Ensure we have at least the queue name
            if not found_any:
                self.logger.warning("No queue status parameters found in PCF message")
                return None
                
            return status_data
            
        except Exception as e:
            self.logger.error("Error extracting queue status: %s", e)
            return None
    
    def extract_multiple_queue_status(self, pcf_messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Extract queue status from multiple PCF messages
        
        Args:
            pcf_messages: List of parsed PCF message dictionaries
            
        Returns:
            List of extracted queue status dictionaries
        """
        extracted_data = []
        
        for message in pcf_messages:
            status = self.extract_queue_status(message)
            if status:
                extracted_data.append(status)
        
        self.logger.info(f"Extracted {len(extracted_data)} queue status records from {len(pcf_messages)} messages")
        return extracted_data
    
    def _normalize_value(self, value: Any, param_name: str) -> Any:
        """
        Normalize extracted values for consistency
        
        Args:
            value: Raw parameter value
            param_name: Parameter name for context-specific handling
            
        Returns:
            Normalized value
        """
        if value is None:
            return None
        
        # Handle bytes
        if isinstance(value, bytes):
            try:
                return value.decode('utf-8', errors='replace').strip()
            except Exception:
                return str(value)
        
        # Handle date/time fields
        if 'DATE' in param_name or 'TIME' in param_name:
            # Keep dates and times as strings in format YYYYMMDD or HHMMSSTH
            return str(value).strip()
        
        # Handle numeric depth and count fields
        if any(x in param_name for x in ['DEPTH', 'COUNT']):
            try:
                return int(value)
            except (ValueError, TypeError):
                return value
        
        # Default: return as string, stripping whitespace
        if isinstance(value, str):
            return value.strip()
        
        return value


class QueueStatusTimeSeriesPublisher:
    """Publish queue status data to time series matrix format"""
    
    def __init__(self, namespace: str = "ibmmq", logger: Optional[logging.Logger] = None):
        """
        Initialize the time series publisher
        
        Args:
            namespace: Prometheus namespace prefix
            logger: Logger instance
        """
        self.namespace = namespace
        self.logger = logger or logging.getLogger(__name__)
        self.metrics = {}
    
    def publish_queue_status(self, queue_data: Dict[str, Any], queue_manager: str = "unknown") -> None:
        """
        Publish queue status data as time series metrics
        
        Args:
            queue_data: Dictionary containing queue status information
            queue_manager: Queue manager name for labeling
        """
        try:
            queue_name = queue_data.get('queue_name', 'unknown')
            timestamp = datetime.fromisoformat(queue_data.get('timestamp', datetime.now(timezone.utc).isoformat()))
            timestamp_unix = int(timestamp.timestamp() * 1000)  # Convert to milliseconds
            
            # Current queue depth metric
            if 'current_q_depth' in queue_data:
                self._add_metric(
                    'queue_depth_current',
                    queue_data['current_q_depth'],
                    {'queue': queue_name, 'queue_manager': queue_manager},
                    timestamp_unix
                )
            
            # Open handles metrics
            if 'open_input_count' in queue_data:
                self._add_metric(
                    'queue_open_input_handles',
                    queue_data['open_input_count'],
                    {'queue': queue_name, 'queue_manager': queue_manager},
                    timestamp_unix
                )
            
            if 'open_output_count' in queue_data:
                self._add_metric(
                    'queue_open_output_handles',
                    queue_data['open_output_count'],
                    {'queue': queue_name, 'queue_manager': queue_manager},
                    timestamp_unix
                )
            
            # Last GET timestamp
            if queue_data.get('last_get_date') or queue_data.get('last_get_time'):
                last_get = self._combine_date_time(
                    queue_data.get('last_get_date'),
                    queue_data.get('last_get_time')
                )
                if last_get:
                    self._add_metric(
                        'queue_last_get_timestamp',
                        last_get,
                        {'queue': queue_name, 'queue_manager': queue_manager},
                        timestamp_unix
                    )
            
            # Last PUT timestamp
            if queue_data.get('last_put_date') or queue_data.get('last_put_time'):
                last_put = self._combine_date_time(
                    queue_data.get('last_put_date'),
                    queue_data.get('last_put_time')
                )
                if last_put:
                    self._add_metric(
                        'queue_last_put_timestamp',
                        last_put,
                        {'queue': queue_name, 'queue_manager': queue_manager},
                        timestamp_unix
                    )
            
            # Application and user information
            if 'application_tag' in queue_data or 'user_identifier' in queue_data:
                labels = {'queue': queue_name, 'queue_manager': queue_manager}
                if queue_data.get('application_tag'):
                    labels['application'] = queue_data['application_tag']
                if queue_data.get('user_identifier'):
                    labels['user'] = queue_data['user_identifier']
                if queue_data.get('channel_name'):
                    labels['channel'] = queue_data['channel_name']
                if queue_data.get('connection_name'):
                    labels['connection'] = queue_data['connection_name']
                
                # Info metric for metadata
                self._add_metric(
                    'queue_status_info',
                    1,
                    labels,
                    timestamp_unix
                )
            
            self.logger.info(f"Published metrics for queue {queue_name}")
            
        except Exception as e:
            self.logger.error(f"Error publishing queue status: {e}")
    
    def publish_multiple_queue_status(self, queue_data_list: List[Dict[str, Any]], queue_manager: str = "unknown") -> None:
        """
        Publish multiple queue status records
        
        Args:
            queue_data_list: List of queue status dictionaries
            queue_manager: Queue manager name for labeling
        """
        for queue_data in queue_data_list:
            self.publish_queue_status(queue_data, queue_manager)
        
        self.logger.info(f"Published {len(queue_data_list)} queue status records to time series")
    
    def _add_metric(self, metric_name: str, value: Any, labels: Dict[str, str], timestamp: int) -> None:
        """
        Add a metric to the time series matrix
        
        Args:
            metric_name: Name of the metric
            value: Metric value
            labels: Dictionary of label key-value pairs
            timestamp: Unix timestamp in milliseconds
        """
        full_name = f"{self.namespace}_{metric_name}"
        
        if full_name not in self.metrics:
            self.metrics[full_name] = []
        
        self.metrics[full_name].append({
            'value': value,
            'labels': labels,
            'timestamp': timestamp
        })
    
    def _combine_date_time(self, date_str: Optional[str], time_str: Optional[str]) -> Optional[int]:
        """
        Combine date and time strings into Unix timestamp
        
        Args:
            date_str: Date in YYYYMMDD format
            time_str: Time in HHMMSSTH format (T=tenths)
            
        Returns:
            Unix timestamp in milliseconds, or None if unable to parse
        """
        try:
            if not date_str or not time_str:
                return None
            
            date_str = str(date_str).strip()
            time_str = str(time_str).strip()
            
            # Parse YYYYMMDD
            if len(date_str) != 8 or not date_str.isdigit():
                return None
            
            year = int(date_str[0:4])
            month = int(date_str[4:6])
            day = int(date_str[6:8])
            
            # Parse HHMMSSTH format (minimum 6 chars for HHMMSS)
            if len(time_str) < 6:
                return None
            
            hour = int(time_str[0:2])
            minute = int(time_str[2:4])
            second = int(time_str[4:6])
            tenths = int(time_str[6]) if len(time_str) > 6 else 0
            microsecond = tenths * 100000
            
            dt = datetime(year, month, day, hour, minute, second, microsecond, tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
            
        except (ValueError, IndexError, TypeError):
            return None
    
    def get_metrics_dict(self) -> Dict[str, List[Dict[str, Any]]]:
        """Get the accumulated metrics dictionary"""
        return self.metrics


class QueueStatusCSVWriter:
    """Write queue status data to CSV file"""
    
    def __init__(self, output_path: str = "queue_status.csv", logger: Optional[logging.Logger] = None):
        """
        Initialize CSV writer
        
        Args:
            output_path: Path to output CSV file
            logger: Logger instance
        """
        self.output_path = Path(output_path)
        self.logger = logger or logging.getLogger(__name__)
        
        # Define CSV columns
        self.fieldnames = [
            'timestamp',
            'queue_name',
            'current_q_depth',
            'open_input_count',
            'open_output_count',
            'last_get_date',
            'last_get_time',
            'last_put_date',
            'last_put_time',
            'application_tag',
            'user_identifier',
            'channel_name',
            'connection_name',
        ]
    
    def write_queue_status(self, queue_data: Dict[str, Any]) -> None:
        """
        Write a single queue status record to CSV
        
        Args:
            queue_data: Dictionary containing queue status information
        """
        try:
            # Check if file exists to determine if we need to write headers
            file_exists = self.output_path.exists()
            
            with open(self.output_path, 'a', newline='', encoding='utf-8') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=self.fieldnames)
                
                # Write header if this is a new file
                if not file_exists:
                    writer.writeheader()
                    self.logger.info(f"Created new CSV file: {self.output_path}")
                
                # Prepare row data
                row = {field: queue_data.get(field, '') for field in self.fieldnames}
                writer.writerow(row)
                
            self.logger.debug(f"Wrote queue status record for {queue_data.get('queue_name', 'unknown')}")
            
        except Exception as e:
            self.logger.error(f"Error writing to CSV: {e}")
    
    def write_multiple_queue_status(self, queue_data_list: List[Dict[str, Any]]) -> None:
        """
        Write multiple queue status records to CSV
        
        Args:
            queue_data_list: List of queue status dictionaries
        """
        for queue_data in queue_data_list:
            self.write_queue_status(queue_data)
        
        self.logger.info(f"Wrote {len(queue_data_list)} queue status records to {self.output_path}")


# Convenience functions for direct usage

def extract_and_publish_queue_status(
    pcf_messages: List[Dict[str, Any]],
    queue_manager: str = "unknown",
    csv_output: Optional[str] = None,
    prometheus_namespace: str = "ibmmq"
) -> Tuple[List[Dict[str, Any]], Dict[str, List[Dict[str, Any]]]]:
    """
    Extract queue status from PCF messages and publish to both time series and CSV
    
    Args:
        pcf_messages: List of parsed PCF message dictionaries
        queue_manager: Queue manager name for labeling
        csv_output: Optional path to CSV output file
        prometheus_namespace: Prometheus namespace prefix
        
    Returns:
        Tuple of (extracted_data_list, time_series_metrics_dict)
    """
    logger = logging.getLogger(__name__)
    
    # Extract queue status
    extractor = QueueStatusExtractor(logger)
    extracted_data = extractor.extract_multiple_queue_status(pcf_messages)
    
    # Publish to time series
    publisher = QueueStatusTimeSeriesPublisher(prometheus_namespace, logger)
    publisher.publish_multiple_queue_status(extracted_data, queue_manager)
    
    # Write to CSV if requested
    if csv_output:
        csv_writer = QueueStatusCSVWriter(csv_output, logger)
        csv_writer.write_multiple_queue_status(extracted_data)
    
    return extracted_data, publisher.get_metrics_dict()


if __name__ == "__main__":
    # Setup basic logging for standalone execution
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s'
    )
    
    logger = logging.getLogger(__name__)
    
    # Example usage with sample data
    sample_pcf_message = {
        'parameters': [
            {'parameter_name': 'MQCA_Q_NAME', 'value': 'TEST.QUEUE'},
            {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 42},
            {'parameter_name': 'MQIA_OPEN_INPUT_COUNT', 'value': 2},
            {'parameter_name': 'MQIA_OPEN_OUTPUT_COUNT', 'value': 1},
            {'parameter_name': 'MQCACF_LAST_GET_DATE', 'value': '20251215'},
            {'parameter_name': 'MQCACF_LAST_GET_TIME', 'value': '120530'},
            {'parameter_name': 'MQCACF_LAST_PUT_DATE', 'value': '20251215'},
            {'parameter_name': 'MQCACF_LAST_PUT_TIME', 'value': '120545'},
            {'parameter_name': 'MQCACF_APPL_TAG', 'value': 'TestApp'},
            {'parameter_name': 'MQCACF_USER_IDENTIFIER', 'value': 'testuser'},
            {'parameter_name': 'MQCACH_CHANNEL_NAME', 'value': 'TEST.CHANNEL'},
            {'parameter_name': 'MQCACH_CONNECTION_NAME', 'value': '192.168.1.100(1414)'},
        ]
    }
    
    extracted, metrics = extract_and_publish_queue_status(
        [sample_pcf_message],
        queue_manager='TEST_QM',
        csv_output='queue_status_test.csv'
    )
    
    logger.info(f"Extracted {len(extracted)} records")
    logger.info(f"Time series metrics: {json.dumps(metrics, indent=2, default=str)}")
