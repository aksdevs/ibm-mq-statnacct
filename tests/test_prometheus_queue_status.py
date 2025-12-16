"""
Prometheus Queue Status Integration Test Suite

Tests for Prometheus exporter queue status processing including:
- Queue status data processing
- Time series metric generation
- CSV export integration
- Prometheus format compatibility

Author: Atul Kumar
Date: December 2025
"""

import pytest
import sys
import os
import json
from unittest.mock import Mock, MagicMock, patch
from datetime import datetime, timezone

# Add src directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from prometheus_exporter import PrometheusMetricsExporter


class TestPrometheusQueueStatusIntegration:
    """Test cases for Prometheus exporter queue status integration"""
    
    def setup_method(self):
        """Setup test fixtures"""
        self.exporter = PrometheusMetricsExporter(namespace="ibmmq")
    
    def test_process_queue_status_data_single_queue(self):
        """Test processing single queue status record"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'TEST.QUEUE',
                'current_q_depth': 42,
                'open_input_count': 1,
                'open_output_count': 2,
            }
        ]
        
        count = self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        assert count == 1
        
        # Verify metrics were added
        metrics = self.exporter.metrics
        assert 'ibmmq_queue_depth_current' in metrics
        assert len(metrics['ibmmq_queue_depth_current']) == 1
    
    def test_process_queue_status_data_multiple_queues(self):
        """Test processing multiple queue status records"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'QUEUE1',
                'current_q_depth': 10,
            },
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'QUEUE2',
                'current_q_depth': 20,
            },
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'QUEUE3',
                'current_q_depth': 30,
            }
        ]
        
        count = self.exporter.process_queue_status_data(queue_status_list, queue_manager='PROD_QM')
        
        assert count == 3
        
        metrics = self.exporter.metrics
        assert len(metrics['ibmmq_queue_depth_current']) == 3
    
    def test_process_queue_status_with_timestamps(self):
        """Test processing queue status with GET/PUT timestamps"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'TEST.QUEUE',
                'current_q_depth': 42,
                'last_get_date': '20251215',
                'last_get_time': '143022',
                'last_put_date': '20251215',
                'last_put_time': '143045',
            }
        ]
        
        count = self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        assert count == 1
        
        metrics = self.exporter.metrics
        assert 'ibmmq_queue_last_get_timestamp' in metrics
        assert 'ibmmq_queue_last_put_timestamp' in metrics
    
    def test_process_queue_status_with_app_info(self):
        """Test processing queue status with application information"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'ORDER.QUEUE',
                'current_q_depth': 100,
                'application_tag': 'OrderProcessor',
                'user_identifier': 'appuser',
                'channel_name': 'ORDER.CHANNEL',
                'connection_name': '192.168.1.100(1414)',
            }
        ]
        
        count = self.exporter.process_queue_status_data(queue_status_list, queue_manager='PROD_QM')
        
        assert count == 1
        
        metrics = self.exporter.metrics
        assert 'ibmmq_queue_status_info' in metrics
        
        info_metric = metrics['ibmmq_queue_status_info'][0]
        assert info_metric['labels']['application'] == 'OrderProcessor'
        assert info_metric['labels']['user'] == 'appuser'
        assert info_metric['labels']['channel'] == 'ORDER.CHANNEL'
    
    def test_combine_date_time_valid(self):
        """Test valid date/time combination"""
        result = self.exporter._combine_date_time('20251215', '143022')
        
        assert result is not None
        assert isinstance(result, int)
    
    def test_combine_date_time_invalid_format(self):
        """Test invalid date/time format"""
        # Invalid date
        result = self.exporter._combine_date_time('invalid', '143022')
        assert result is None
        
        # Invalid time
        result = self.exporter._combine_date_time('20251215', 'invalid')
        assert result is None
        
        # None values
        result = self.exporter._combine_date_time(None, '143022')
        assert result is None
    
    def test_prometheus_format_with_queue_status(self):
        """Test Prometheus format output includes queue status metrics"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'TEST.QUEUE',
                'current_q_depth': 42,
                'application_tag': 'TestApp',
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        output = self.exporter.export_prometheus_format()
        
        # Verify output contains queue status metrics
        assert 'ibmmq_queue_depth_current' in output
        assert 'queue="TEST.QUEUE"' in output
        assert '42' in output
    
    def test_json_export_with_queue_status(self):
        """Test JSON export includes queue status metrics"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'TEST.QUEUE',
                'current_q_depth': 42,
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        json_output = self.exporter.export_json_format()
        
        assert 'ibmmq_queue_depth_current' in json_output['metrics']
        assert len(json_output['metrics']['ibmmq_queue_depth_current']) == 1
    
    def test_process_mq_data_with_queue_status(self):
        """Test processing MQ data including queue status"""
        mq_data = {
            'collection_info': {
                'queue_manager': 'TEST_QM',
                'timestamp': datetime.now(timezone.utc).isoformat(),
            },
            'statistics_data': [
                {
                    'timestamp': datetime.now(timezone.utc).isoformat(),
                    'queue_name': 'TEST.QUEUE',
                    'current_q_depth': 42,
                }
            ],
            'accounting_data': []
        }
        
        self.exporter.process_mq_data(mq_data)
        
        # Verify metrics were processed
        assert len(self.exporter.metrics) > 0


class TestPrometheusQueueStatusMetrics:
    """Test queue status metric labels and values"""
    
    def setup_method(self):
        """Setup test fixtures"""
        self.exporter = PrometheusMetricsExporter()
    
    def test_queue_depth_metric_labels(self):
        """Test queue depth metric includes correct labels"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'ORDER.QUEUE',
                'current_q_depth': 100,
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='PROD_QM')
        
        metrics = self.exporter.metrics['ibmmq_queue_depth_current']
        assert len(metrics) == 1
        
        labels = metrics[0]['labels']
        assert labels['queue'] == 'ORDER.QUEUE'
        assert labels['queue_manager'] == 'PROD_QM'
    
    def test_handle_count_metrics(self):
        """Test open handle count metrics"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'TEST.QUEUE',
                'open_input_count': 3,
                'open_output_count': 2,
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        # Check input handles
        input_metrics = self.exporter.metrics['ibmmq_queue_open_input_handles']
        assert len(input_metrics) == 1
        assert input_metrics[0]['value'] == 3
        
        # Check output handles
        output_metrics = self.exporter.metrics['ibmmq_queue_open_output_handles']
        assert len(output_metrics) == 1
        assert output_metrics[0]['value'] == 2
    
    def test_status_info_metric_completeness(self):
        """Test queue status info metric includes all relevant information"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'AUDIT.QUEUE',
                'current_q_depth': 50,
                'application_tag': 'AuditService',
                'user_identifier': 'audituser',
                'channel_name': 'AUDIT.CHANNEL',
                'connection_name': '192.168.1.50(1414)',
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='AUDIT_QM')
        
        info_metrics = self.exporter.metrics['ibmmq_queue_status_info']
        assert len(info_metrics) == 1
        
        labels = info_metrics[0]['labels']
        assert labels['queue'] == 'AUDIT.QUEUE'
        assert labels['application'] == 'AuditService'
        assert labels['user'] == 'audituser'
        assert labels['channel'] == 'AUDIT.CHANNEL'
        assert labels['connection'] == '192.168.1.50(1414)'


class TestPrometheusQueueStatusEdgeCases:
    """Test edge cases in queue status processing"""
    
    def setup_method(self):
        """Setup test fixtures"""
        self.exporter = PrometheusMetricsExporter()
    
    def test_empty_queue_status_list(self):
        """Test handling of empty queue status list"""
        count = self.exporter.process_queue_status_data([], queue_manager='TEST_QM')
        assert count == 0
    
    def test_queue_status_with_zero_depth(self):
        """Test queue status with zero depth"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'EMPTY.QUEUE',
                'current_q_depth': 0,
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        metrics = self.exporter.metrics['ibmmq_queue_depth_current']
        assert metrics[0]['value'] == 0
    
    def test_queue_status_with_large_depth(self):
        """Test queue status with very large depth value"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'LARGE.QUEUE',
                'current_q_depth': 9999999,
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        metrics = self.exporter.metrics['ibmmq_queue_depth_current']
        assert metrics[0]['value'] == 9999999
    
    def test_queue_status_with_special_characters(self):
        """Test queue status with special characters in queue name"""
        queue_status_list = [
            {
                'timestamp': datetime.now(timezone.utc).isoformat(),
                'queue_name': 'QUEUE.WITH.DOTS.AND_UNDERSCORES',
                'current_q_depth': 42,
            }
        ]
        
        self.exporter.process_queue_status_data(queue_status_list, queue_manager='TEST_QM')
        
        output = self.exporter.export_prometheus_format()
        assert 'QUEUE.WITH.DOTS.AND_UNDERSCORES' in output


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
