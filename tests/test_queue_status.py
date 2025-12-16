"""
Queue Status Extraction and Publishing Test Suite

Tests for queue status extraction functionality including:
- MQCMD_INQUIRE_Q_STATUS parameter extraction
- Queue depth and handle count metrics
- Last GET/PUT timestamp parsing
- Application tag and user identifier extraction
- Time series and CSV output

Author: Atul Kumar
Date: December 2025
"""

import pytest
import sys
import os
import csv
import json
from datetime import datetime, timezone
from unittest.mock import Mock, MagicMock, patch
from pathlib import Path
import tempfile

# Add src directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from dis_ql_status import (
    QueueStatusExtractor, 
    QueueStatusTimeSeriesPublisher, 
    QueueStatusCSVWriter,
    extract_and_publish_queue_status
)


class TestQueueStatusExtractor:
    """Test cases for queue status data extraction"""
    
    def setup_method(self):
        """Setup test fixtures"""
        self.extractor = QueueStatusExtractor()
    
    def test_extract_queue_status_basic(self):
        """Test basic queue status extraction"""
        pcf_message = {
            'parameters': [
                {'parameter_name': 'MQCA_Q_NAME', 'value': 'TEST.QUEUE'},
                {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 42},
            ]
        }
        
        result = self.extractor.extract_queue_status(pcf_message)
        
        assert result is not None
        assert result['queue_name'] == 'TEST.QUEUE'
        assert result['current_q_depth'] == 42
        assert 'timestamp' in result
    
    def test_extract_queue_status_comprehensive(self):
        """Test comprehensive queue status extraction with all parameters"""
        pcf_message = {
            'parameters': [
                {'parameter_name': 'MQCA_Q_NAME', 'value': 'ORDER.REQUEST'},
                {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 100},
                {'parameter_name': 'MQIA_OPEN_INPUT_COUNT', 'value': 2},
                {'parameter_name': 'MQIA_OPEN_OUTPUT_COUNT', 'value': 3},
                {'parameter_name': 'MQCACF_LAST_GET_DATE', 'value': '20251215'},
                {'parameter_name': 'MQCACF_LAST_GET_TIME', 'value': '143022'},
                {'parameter_name': 'MQCACF_LAST_PUT_DATE', 'value': '20251215'},
                {'parameter_name': 'MQCACF_LAST_PUT_TIME', 'value': '143045'},
                {'parameter_name': 'MQCACF_APPL_TAG', 'value': 'OrderProcessor'},
                {'parameter_name': 'MQCACF_USER_IDENTIFIER', 'value': 'appuser'},
                {'parameter_name': 'MQCACH_CHANNEL_NAME', 'value': 'ORDER.CHANNEL'},
                {'parameter_name': 'MQCACH_CONNECTION_NAME', 'value': '192.168.1.100(1414)'},
            ]
        }
        
        result = self.extractor.extract_queue_status(pcf_message)
        
        assert result is not None
        assert result['queue_name'] == 'ORDER.REQUEST'
        assert result['current_q_depth'] == 100
        assert result['open_input_count'] == 2
        assert result['open_output_count'] == 3
        assert result['last_get_date'] == '20251215'
        assert result['last_get_time'] == '143022'
        assert result['last_put_date'] == '20251215'
        assert result['last_put_time'] == '143045'
        assert result['application_tag'] == 'OrderProcessor'
        assert result['user_identifier'] == 'appuser'
        assert result['channel_name'] == 'ORDER.CHANNEL'
        assert result['connection_name'] == '192.168.1.100(1414)'
    
    def test_extract_queue_status_with_bytes(self):
        """Test extraction with byte values (as returned by actual PCF parsing)"""
        pcf_message = {
            'parameters': [
                {'parameter_name': 'MQCA_Q_NAME', 'value': b'TEST.QUEUE'},
                {'parameter_name': 'MQCACF_APPL_TAG', 'value': b'TestApp'},
                {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 50},
            ]
        }
        
        result = self.extractor.extract_queue_status(pcf_message)
        
        assert result is not None
        assert result['queue_name'] == 'TEST.QUEUE'
        assert result['application_tag'] == 'TestApp'
        assert result['current_q_depth'] == 50
    
    def test_extract_queue_status_missing_queue_name(self):
        """Test extraction when queue name is missing"""
        pcf_message = {
            'parameters': [
                {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 42},
            ]
        }
        
        # Should still extract data even without queue name
        result = self.extractor.extract_queue_status(pcf_message)
        assert result is not None
        assert result.get('current_q_depth') == 42
    
    def test_extract_multiple_queue_status(self):
        """Test extraction from multiple PCF messages"""
        pcf_messages = [
            {
                'parameters': [
                    {'parameter_name': 'MQCA_Q_NAME', 'value': 'QUEUE1'},
                    {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 10},
                ]
            },
            {
                'parameters': [
                    {'parameter_name': 'MQCA_Q_NAME', 'value': 'QUEUE2'},
                    {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 20},
                ]
            },
            {
                'parameters': [
                    {'parameter_name': 'MQCA_Q_NAME', 'value': 'QUEUE3'},
                    {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 30},
                ]
            }
        ]
        
        results = self.extractor.extract_multiple_queue_status(pcf_messages)
        
        assert len(results) == 3
        assert results[0]['queue_name'] == 'QUEUE1'
        assert results[1]['queue_name'] == 'QUEUE2'
        assert results[2]['queue_name'] == 'QUEUE3'
        assert results[0]['current_q_depth'] == 10
        assert results[1]['current_q_depth'] == 20
        assert results[2]['current_q_depth'] == 30
    
    def test_normalize_value_numeric(self):
        """Test value normalization for numeric fields"""
        # Test depth/count normalization
        result = self.extractor._normalize_value(42, 'MQIA_CURRENT_Q_DEPTH')
        assert result == 42
        assert isinstance(result, int)
    
    def test_normalize_value_date_time(self):
        """Test value normalization for date/time fields"""
        date_result = self.extractor._normalize_value('20251215', 'MQCACF_LAST_GET_DATE')
        assert date_result == '20251215'
        
        time_result = self.extractor._normalize_value('143022', 'MQCACF_LAST_GET_TIME')
        assert time_result == '143022'
    
    def test_normalize_value_strings(self):
        """Test value normalization for string fields"""
        # String with whitespace
        result = self.extractor._normalize_value('  TestApp  ', 'MQCACF_APPL_TAG')
        assert result == 'TestApp'
        
        # Bytes
        result = self.extractor._normalize_value(b'TestApp', 'MQCACF_APPL_TAG')
        assert result == 'TestApp'


class TestQueueStatusTimeSeriesPublisher:
    """Test cases for time series metric publishing"""
    
    def setup_method(self):
        """Setup test fixtures"""
        self.publisher = QueueStatusTimeSeriesPublisher(namespace="test_ibmmq")
    
    def test_publish_queue_status_basic(self):
        """Test basic queue status publishing"""
        queue_data = {
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'queue_name': 'TEST.QUEUE',
            'current_q_depth': 42,
        }
        
        self.publisher.publish_queue_status(queue_data, queue_manager='TEST_QM')
        
        metrics = self.publisher.get_metrics_dict()
        assert 'test_ibmmq_queue_depth_current' in metrics
        assert len(metrics['test_ibmmq_queue_depth_current']) == 1
        assert metrics['test_ibmmq_queue_depth_current'][0]['value'] == 42
    
    def test_publish_queue_status_comprehensive(self):
        """Test comprehensive queue status publishing with all metrics"""
        queue_data = {
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'queue_name': 'ORDER.QUEUE',
            'current_q_depth': 100,
            'open_input_count': 2,
            'open_output_count': 3,
            'last_get_date': '20251215',
            'last_get_time': '143022',
            'last_put_date': '20251215',
            'last_put_time': '143045',
            'application_tag': 'OrderProcessor',
            'user_identifier': 'appuser',
            'channel_name': 'ORDER.CHANNEL',
            'connection_name': '192.168.1.100(1414)',
        }
        
        self.publisher.publish_queue_status(queue_data, queue_manager='PROD_QM')
        
        metrics = self.publisher.get_metrics_dict()
        
        # Verify depth metrics
        assert 'test_ibmmq_queue_depth_current' in metrics
        assert 'test_ibmmq_queue_open_input_handles' in metrics
        assert 'test_ibmmq_queue_open_output_handles' in metrics
        
        # Verify timestamp metrics
        assert 'test_ibmmq_queue_last_get_timestamp' in metrics
        assert 'test_ibmmq_queue_last_put_timestamp' in metrics
        
        # Verify info metric
        assert 'test_ibmmq_queue_status_info' in metrics
        
        # Verify labels
        info_metric = metrics['test_ibmmq_queue_status_info'][0]
        assert info_metric['labels']['queue'] == 'ORDER.QUEUE'
        assert info_metric['labels']['queue_manager'] == 'PROD_QM'
        assert info_metric['labels']['application'] == 'OrderProcessor'
        assert info_metric['labels']['user'] == 'appuser'
    
    def test_publish_multiple_queue_status(self):
        """Test publishing multiple queue status records"""
        queue_data_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'QUEUE1',
                'current_q_depth': 10,
            },
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'QUEUE2',
                'current_q_depth': 20,
            }
        ]
        
        self.publisher.publish_multiple_queue_status(queue_data_list, queue_manager='TEST_QM')
        
        metrics = self.publisher.get_metrics_dict()
        depth_metrics = metrics['test_ibmmq_queue_depth_current']
        
        assert len(depth_metrics) == 2
        assert depth_metrics[0]['labels']['queue'] == 'QUEUE1'
        assert depth_metrics[1]['labels']['queue'] == 'QUEUE2'
    
    def test_combine_date_time_valid(self):
        """Test valid date/time combination"""
        result = self.publisher._combine_date_time('20251215', '143022')
        
        assert result is not None
        assert isinstance(result, int)
        # Verify it's a reasonable timestamp
        assert result > 0
    
    def test_combine_date_time_with_tenths(self):
        """Test date/time combination with tenths of seconds"""
        result = self.publisher._combine_date_time('20251215', '1430225')
        
        assert result is not None
        assert isinstance(result, int)
    
    def test_combine_date_time_invalid_date(self):
        """Test with invalid date"""
        result = self.publisher._combine_date_time('invalid', '143022')
        assert result is None
    
    def test_combine_date_time_invalid_time(self):
        """Test with invalid time"""
        result = self.publisher._combine_date_time('20251215', '25:00:00')
        assert result is None
    
    def test_combine_date_time_none_values(self):
        """Test with None values"""
        assert self.publisher._combine_date_time(None, '143022') is None
        assert self.publisher._combine_date_time('20251215', None) is None
        assert self.publisher._combine_date_time(None, None) is None


class TestQueueStatusCSVWriter:
    """Test cases for CSV file output"""
    
    def test_write_queue_status_new_file(self):
        """Test writing queue status to a new CSV file"""
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = os.path.join(tmpdir, 'queue_status.csv')
            writer = QueueStatusCSVWriter(csv_path)
            
            queue_data = {
                'timestamp': '2025-12-15T14:30:22.000000+00:00',
                'queue_name': 'TEST.QUEUE',
                'current_q_depth': 42,
                'open_input_count': 1,
                'open_output_count': 2,
                'last_get_date': '20251215',
                'last_get_time': '143022',
                'last_put_date': '20251215',
                'last_put_time': '143045',
                'application_tag': 'TestApp',
                'user_identifier': 'testuser',
                'channel_name': 'TEST.CHANNEL',
                'connection_name': '192.168.1.100(1414)',
            }
            
            writer.write_queue_status(queue_data)
            
            # Verify file was created
            assert os.path.exists(csv_path)
            
            # Verify CSV content
            with open(csv_path, 'r') as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                
                assert len(rows) == 1
                assert rows[0]['queue_name'] == 'TEST.QUEUE'
                assert rows[0]['current_q_depth'] == '42'
                assert rows[0]['application_tag'] == 'TestApp'
    
    def test_write_multiple_queue_status(self):
        """Test writing multiple queue status records to CSV"""
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = os.path.join(tmpdir, 'queue_status.csv')
            writer = QueueStatusCSVWriter(csv_path)
            
            queue_data_list = [
                {
                    'timestamp': '2025-12-15T14:30:22.000000+00:00',
                    'queue_name': 'QUEUE1',
                    'current_q_depth': 10,
                },
                {
                    'timestamp': '2025-12-15T14:30:23.000000+00:00',
                    'queue_name': 'QUEUE2',
                    'current_q_depth': 20,
                },
                {
                    'timestamp': '2025-12-15T14:30:24.000000+00:00',
                    'queue_name': 'QUEUE3',
                    'current_q_depth': 30,
                }
            ]
            
            writer.write_multiple_queue_status(queue_data_list)
            
            # Verify CSV content
            with open(csv_path, 'r') as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                
                assert len(rows) == 3
                assert rows[0]['queue_name'] == 'QUEUE1'
                assert rows[1]['queue_name'] == 'QUEUE2'
                assert rows[2]['queue_name'] == 'QUEUE3'
    
    def test_append_to_existing_csv(self):
        """Test appending to existing CSV file"""
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = os.path.join(tmpdir, 'queue_status.csv')
            writer = QueueStatusCSVWriter(csv_path)
            
            # Write first record
            queue_data1 = {
                'timestamp': '2025-12-15T14:30:22.000000+00:00',
                'queue_name': 'QUEUE1',
                'current_q_depth': 10,
            }
            writer.write_queue_status(queue_data1)
            
            # Write second record
            queue_data2 = {
                'timestamp': '2025-12-15T14:30:23.000000+00:00',
                'queue_name': 'QUEUE2',
                'current_q_depth': 20,
            }
            writer.write_queue_status(queue_data2)
            
            # Verify both records are in file
            with open(csv_path, 'r') as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                
                assert len(rows) == 2
                assert rows[0]['queue_name'] == 'QUEUE1'
                assert rows[1]['queue_name'] == 'QUEUE2'


class TestQueueStatusIntegration:
    """Integration tests for queue status extraction and publishing"""
    
    def test_extract_and_publish_queue_status(self):
        """Test end-to-end extraction and publishing"""
        pcf_messages = [
            {
                'parameters': [
                    {'parameter_name': 'MQCA_Q_NAME', 'value': 'QUEUE1'},
                    {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 10},
                    {'parameter_name': 'MQCACF_APPL_TAG', 'value': 'App1'},
                ]
            },
            {
                'parameters': [
                    {'parameter_name': 'MQCA_Q_NAME', 'value': 'QUEUE2'},
                    {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 20},
                    {'parameter_name': 'MQCACF_APPL_TAG', 'value': 'App2'},
                ]
            }
        ]
        
        extracted, metrics = extract_and_publish_queue_status(
            pcf_messages,
            queue_manager='TEST_QM'
        )
        
        assert len(extracted) == 2
        assert extracted[0]['queue_name'] == 'QUEUE1'
        assert extracted[1]['queue_name'] == 'QUEUE2'
        
        assert 'ibmmq_queue_depth_current' in metrics
        assert len(metrics['ibmmq_queue_depth_current']) == 2
    
    def test_extract_and_publish_with_csv(self):
        """Test extraction, publishing, and CSV output"""
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = os.path.join(tmpdir, 'queue_status.csv')
            
            pcf_messages = [
                {
                    'parameters': [
                        {'parameter_name': 'MQCA_Q_NAME', 'value': 'TEST.QUEUE'},
                        {'parameter_name': 'MQIA_CURRENT_Q_DEPTH', 'value': 42},
                        {'parameter_name': 'MQCACF_LAST_GET_DATE', 'value': '20251215'},
                        {'parameter_name': 'MQCACF_LAST_GET_TIME', 'value': '143022'},
                    ]
                }
            ]
            
            extracted, metrics = extract_and_publish_queue_status(
                pcf_messages,
                queue_manager='TEST_QM',
                csv_output=csv_path
            )
            
            # Verify CSV was created
            assert os.path.exists(csv_path)
            
            with open(csv_path, 'r') as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                assert len(rows) == 1
                assert rows[0]['queue_name'] == 'TEST.QUEUE'


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
