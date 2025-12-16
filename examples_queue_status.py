"""
IBM MQ Queue Status Monitoring Example

Demonstrates comprehensive queue status monitoring using the dis_ql_status module.
This example shows how to:
  1. Connect to IBM MQ queue manager
  2. Discover local queues
  3. Retrieve queue status (depth, handles, timestamps)
  4. Extract handle information (application, user, channel)
  5. Export metrics to Prometheus format
  6. Save data to CSV

Usage:
  python examples_queue_status.py

Requirements:
  - IBM MQ queue manager running and accessible
  - Configure connection details in src/config.py
  - Python dependencies from requirements.txt

Author: Atul Kumar
Date: December 2025
"""

import sys
import os
import logging
from datetime import datetime, timezone

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

import pymqi
from pymqi import CMQC, CMQCFC
from config import MQ_CONFIG
from dis_ql_status import (
    QueueStatusExtractor,
    extract_and_publish_queue_status
)
from prometheus_exporter import PrometheusMetricsExporter
from pcf_parser import PCFParser

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def connect_to_qmgr():
    """Connect to the queue manager"""
    try:
        logger.info(f"Connecting to queue manager: {MQ_CONFIG['queue_manager']}")
        logger.info(f"Channel: {MQ_CONFIG['channel']}, Host: {MQ_CONFIG['connection_name']}")
        
        # Create connection details
        cd = pymqi.CD()
        cd.ChannelName = MQ_CONFIG['channel'].encode('utf-8')
        cd.ConnectionName = MQ_CONFIG['connection_name'].encode('utf-8')
        cd.ChannelType = CMQC.MQCHT_CLNTCONN
        cd.TransportType = CMQC.MQXPT_TCP
        
        # Optional: Set user credentials if required
        if MQ_CONFIG.get('user'):
            cd.UserIdentifier = MQ_CONFIG['user'].encode('utf-8')
            if MQ_CONFIG.get('password'):
                cd.Password = MQ_CONFIG['password'].encode('utf-8')
        
        # Connect to queue manager
        qmgr = pymqi.QueueManager(None)
        qmgr.connect_with_options(MQ_CONFIG['queue_manager'].encode('utf-8'), cd)
        
        logger.info(f"✓ Successfully connected to {MQ_CONFIG['queue_manager']}")
        return qmgr
        
    except pymqi.MQMIError as e:
        logger.error(f"✗ Failed to connect: {e}")
        logger.error(f"   Completion Code: {e.comp}, Reason Code: {e.reason}")
        return None


def get_local_queues(qmgr, queue_pattern='*'):
    """Get list of local queue names"""
    try:
        logger.info(f"Getting local queue names for pattern: {queue_pattern}")
        
        pcf = pymqi.PCFExecute(qmgr)
        
        # Query for local queues only
        args = {
            CMQC.MQCA_Q_NAME: queue_pattern.encode('utf-8'),
            CMQC.MQIA_Q_TYPE: CMQC.MQQT_LOCAL,  # Local queues only
        }
        
        responses = pcf.MQCMD_INQUIRE_Q(args)
        
        queue_names = []
        for response in responses:
            qname = response.get(CMQC.MQCA_Q_NAME, b'').decode('utf-8').strip()
            if qname:
                queue_names.append(qname)
        
        logger.info(f"✓ Found {len(queue_names)} local queues")
        return queue_names
        
    except pymqi.MQMIError as e:
        logger.error(f"✗ Failed to get queue list: {e}")
        return []


def inquire_queue_status(qmgr, queue_pattern='*', status_type=CMQCFC.MQIACF_Q_STATUS):
    """
    Send MQCMD_INQUIRE_Q_STATUS command to get queue status
    
    Args:
        qmgr: Connected queue manager
        queue_pattern: Queue name pattern (default '*' for all queues)
        status_type: Status type (MQIACF_Q_STATUS or MQIACF_Q_HANDLE)
    
    Returns:
        List of PCF response messages
    """
    try:
        logger.info(f"Querying queue status for pattern: {queue_pattern}")
        
        pcf = pymqi.PCFExecute(qmgr)
        
        # Build the INQUIRE Q STATUS command
        args = {
            CMQC.MQCA_Q_NAME: queue_pattern.encode('utf-8'),
            CMQCFC.MQIACF_Q_STATUS_TYPE: status_type,
        }
        
        # Request specific attributes
        attrs = [
            CMQC.MQCA_Q_NAME,
            CMQC.MQIA_CURRENT_Q_DEPTH,
            CMQC.MQIA_OPEN_INPUT_COUNT,
            CMQC.MQIA_OPEN_OUTPUT_COUNT,
            CMQCFC.MQCACF_LAST_GET_DATE,
            CMQCFC.MQCACF_LAST_GET_TIME,
            CMQCFC.MQCACF_LAST_PUT_DATE,
            CMQCFC.MQCACF_LAST_PUT_TIME,
        ]
        
        args[CMQCFC.MQIACF_Q_STATUS_ATTRS] = attrs
        
        # Execute the command
        logger.info("Executing MQCMD_INQUIRE_Q_STATUS...")
        responses = pcf.MQCMD_INQUIRE_Q_STATUS(args)
        
        logger.info(f"✓ Received {len(responses)} queue status responses")
        return responses
        
    except pymqi.MQMIError as e:
        logger.error(f"✗ PCF command failed: {e}")
        logger.error(f"   Completion Code: {e.comp}, Reason Code: {e.reason}")
        return []


def inquire_queue_handles(qmgr, queue_pattern='*'):
    """
    Get handle-level information for queues (application, user, channel, connection)
    
    Args:
        qmgr: Connected queue manager
        queue_pattern: Queue name pattern
    
    Returns:
        Dictionary mapping queue names to their handle information
    """
    try:
        logger.info(f"Querying queue handles for pattern: {queue_pattern}")
        
        pcf = pymqi.PCFExecute(qmgr)
        
        # Build the INQUIRE Q STATUS command with HANDLE type
        args = {
            CMQC.MQCA_Q_NAME: queue_pattern.encode('utf-8'),
            CMQCFC.MQIACF_Q_STATUS_TYPE: CMQCFC.MQIACF_Q_HANDLE,
        }
        
        # Request handle-specific attributes
        attrs = [
            CMQC.MQCA_Q_NAME,
            CMQCFC.MQCACF_APPL_TAG,
            CMQCFC.MQCACF_USER_IDENTIFIER,
            CMQCFC.MQCACH_CHANNEL_NAME,
            CMQCFC.MQCACH_CONNECTION_NAME,
            CMQCFC.MQIACF_OPEN_TYPE,  # Input or output
        ]
        
        args[CMQCFC.MQIACF_Q_STATUS_ATTRS] = attrs
        
        # Execute the command
        logger.info("Executing MQCMD_INQUIRE_Q_STATUS (handle level)...")
        responses = pcf.MQCMD_INQUIRE_Q_STATUS(args)
        
        # Group handle information by queue name
        queue_handles = {}
        for response in responses:
            qname = response.get(CMQC.MQCA_Q_NAME, b'').decode('utf-8').strip()
            if not qname:
                continue
            
            handle_info = {
                'application_tag': response.get(CMQCFC.MQCACF_APPL_TAG, b'').decode('utf-8').strip() if isinstance(response.get(CMQCFC.MQCACF_APPL_TAG), bytes) else '',
                'user_identifier': response.get(CMQCFC.MQCACF_USER_IDENTIFIER, b'').decode('utf-8').strip() if isinstance(response.get(CMQCFC.MQCACF_USER_IDENTIFIER), bytes) else '',
                'channel_name': response.get(CMQCFC.MQCACH_CHANNEL_NAME, b'').decode('utf-8').strip() if isinstance(response.get(CMQCFC.MQCACH_CHANNEL_NAME), bytes) else '',
                'connection_name': response.get(CMQCFC.MQCACH_CONNECTION_NAME, b'').decode('utf-8').strip() if isinstance(response.get(CMQCFC.MQCACH_CONNECTION_NAME), bytes) else '',
                'open_type': response.get(CMQCFC.MQIACF_OPEN_TYPE, 0)
            }
            
            # Store first non-empty handle info for each queue
            if qname not in queue_handles:
                queue_handles[qname] = handle_info
            elif not queue_handles[qname].get('application_tag') and handle_info.get('application_tag'):
                # Update with better info if current is empty
                queue_handles[qname] = handle_info
        
        logger.info(f"✓ Found handle info for {len(queue_handles)} queues")
        return queue_handles
        
    except pymqi.MQMIError as e:
        logger.error(f"✗ Handle query failed: {e}")
        return {}


def parse_pcf_response(response, handle_info=None):
    """Parse a single PCF response into our expected format
    
    Args:
        response: PCF response dictionary
        handle_info: Optional handle information to merge
    """
    parameters = []
    
    for key, value in response.items():
        # Get parameter name
        if isinstance(key, int):
            param_name = get_param_name(key)
        else:
            param_name = str(key)
        
        # Decode bytes if needed
        if isinstance(value, bytes):
            try:
                value = value.decode('utf-8').strip()
            except:
                pass
        
        parameters.append({
            'parameter_name': param_name,
            'parameter_id': key if isinstance(key, int) else 0,
            'value': value
        })
    
    # Add handle information if provided
    if handle_info:
        if handle_info.get('application_tag'):
            parameters.append({
                'parameter_name': 'MQCACF_APPL_TAG',
                'parameter_id': CMQCFC.MQCACF_APPL_TAG,
                'value': handle_info['application_tag']
            })
        if handle_info.get('user_identifier'):
            parameters.append({
                'parameter_name': 'MQCACF_USER_IDENTIFIER',
                'parameter_id': CMQCFC.MQCACF_USER_IDENTIFIER,
                'value': handle_info['user_identifier']
            })
        if handle_info.get('channel_name'):
            parameters.append({
                'parameter_name': 'MQCACH_CHANNEL_NAME',
                'parameter_id': CMQCFC.MQCACH_CHANNEL_NAME,
                'value': handle_info['channel_name']
            })
        if handle_info.get('connection_name'):
            parameters.append({
                'parameter_name': 'MQCACH_CONNECTION_NAME',
                'parameter_id': CMQCFC.MQCACH_CONNECTION_NAME,
                'value': handle_info['connection_name']
            })
    
    return {
        'parameters': parameters,
        'message_type': 'queue_status',
        'timestamp': datetime.now(timezone.utc).isoformat()
    }


def get_param_name(param_id):
    """Get parameter name from ID"""
    param_map = {
        CMQC.MQCA_Q_NAME: 'MQCA_Q_NAME',
        CMQC.MQIA_CURRENT_Q_DEPTH: 'MQIA_CURRENT_Q_DEPTH',
        CMQC.MQIA_OPEN_INPUT_COUNT: 'MQIA_OPEN_INPUT_COUNT',
        CMQC.MQIA_OPEN_OUTPUT_COUNT: 'MQIA_OPEN_OUTPUT_COUNT',
        CMQCFC.MQCACF_LAST_GET_DATE: 'MQCACF_LAST_GET_DATE',
        CMQCFC.MQCACF_LAST_GET_TIME: 'MQCACF_LAST_GET_TIME',
        CMQCFC.MQCACF_LAST_PUT_DATE: 'MQCACF_LAST_PUT_DATE',
        CMQCFC.MQCACF_LAST_PUT_TIME: 'MQCACF_LAST_PUT_TIME',
        CMQCFC.MQCACF_APPL_TAG: 'MQCACF_APPL_TAG',
        CMQCFC.MQCACF_USER_IDENTIFIER: 'MQCACF_USER_IDENTIFIER',
        CMQCFC.MQCACH_CHANNEL_NAME: 'MQCACH_CHANNEL_NAME',
        CMQCFC.MQCACH_CONNECTION_NAME: 'MQCACH_CONNECTION_NAME',
    }
    return param_map.get(param_id, f'UNKNOWN_{param_id}')


def main():
    """Main test function"""
    print()
    print("=" * 70)
    print("IBM MQ Queue Status - Real Queue Manager Test")
    print("=" * 70)
    print()
    
    # Connect to queue manager
    qmgr = connect_to_qmgr()
    if not qmgr:
        print("\n✗ Failed to connect to queue manager")
        print("  Please ensure:")
        print("  1. Queue manager is running")
        print("  2. Channel is defined and started")
        print("  3. Connection details in src/config.py are correct")
        return 1
    
    try:
        # Get list of local queues first
        print()
        print("-" * 70)
        print("Step 1: Getting Local Queue Names")
        print("-" * 70)
        
        local_queues = get_local_queues(qmgr, '*')
        
        if not local_queues:
            print("\n✗ No local queues found")
            return 1
        
        print(f"\n✓ Found {len(local_queues)} local queues")
        print(f"\nLocal Queues:")
        for i, qname in enumerate(local_queues[:10], 1):  # Show first 10
            print(f"  {i}. {qname}")
        if len(local_queues) > 10:
            print(f"  ... and {len(local_queues) - 10} more")
        
        # Get queue status for all local queues
        print()
        print("-" * 70)
        print("Step 2: Retrieving Queue Status from MQ")
        print("-" * 70)
        
        responses = inquire_queue_status(qmgr, '*')
        
        if not responses:
            print("\n✗ No queue status data available")
            return 1
        
        print(f"\n✓ Retrieved status for {len(responses)} queue(s)")
        
        # Get handle information (application, user, channel, connection)
        print()
        print("-" * 70)
        print("Step 3: Retrieving Queue Handle Information")
        print("-" * 70)
        
        handle_info_map = inquire_queue_handles(qmgr, '*')
        print(f"\n✓ Retrieved handle info for {len(handle_info_map)} queue(s) with open handles")
        
        # Parse responses into our format
        print()
        print("-" * 70)
        print("Step 4: Parsing PCF Responses")
        print("-" * 70)
        
        parsed_messages = []
        for i, response in enumerate(responses, 1):
            # Get queue name to lookup handle info
            queue_name = response.get(CMQC.MQCA_Q_NAME, b'UNKNOWN')
            if isinstance(queue_name, bytes):
                queue_name = queue_name.decode('utf-8').strip()
            
            # Get handle info for this queue if available
            handle_info = handle_info_map.get(queue_name)
            
            # Parse with handle info
            parsed = parse_pcf_response(response, handle_info)
            parsed_messages.append(parsed)
            
            # Show queue info
            depth = response.get(CMQC.MQIA_CURRENT_Q_DEPTH, 0)
            input_count = response.get(CMQC.MQIA_OPEN_INPUT_COUNT, 0)
            output_count = response.get(CMQC.MQIA_OPEN_OUTPUT_COUNT, 0)
            
            print(f"\nQueue {i}: {queue_name}")
            print(f"  - Current Depth: {depth}")
            print(f"  - Open Input Handles: {input_count}")
            print(f"  - Open Output Handles: {output_count}")
            
            # Show last put/get dates if present in raw response
            last_put_date = response.get(CMQCFC.MQCACF_LAST_PUT_DATE)
            last_put_time = response.get(CMQCFC.MQCACF_LAST_PUT_TIME)
            last_get_date = response.get(CMQCFC.MQCACF_LAST_GET_DATE)
            last_get_time = response.get(CMQCFC.MQCACF_LAST_GET_TIME)
            
            if last_put_date:
                put_date_str = last_put_date.decode('utf-8').strip() if isinstance(last_put_date, bytes) else str(last_put_date)
                put_time_str = last_put_time.decode('utf-8').strip() if isinstance(last_put_time, bytes) else str(last_put_time) if last_put_time else ''
                print(f"  - Last PUT: {put_date_str} {put_time_str}")
            
            if last_get_date:
                get_date_str = last_get_date.decode('utf-8').strip() if isinstance(last_get_date, bytes) else str(last_get_date)
                get_time_str = last_get_time.decode('utf-8').strip() if isinstance(last_get_time, bytes) else str(last_get_time) if last_get_time else ''
                print(f"  - Last GET: {get_date_str} {get_time_str}")
            
            # Show handle info if available
            if handle_info:
                if handle_info.get('application_tag'):
                    print(f"  - Application: {handle_info['application_tag']}")
                if handle_info.get('user_identifier'):
                    print(f"  - User: {handle_info['user_identifier']}")
                if handle_info.get('channel_name'):
                    print(f"  - Channel: {handle_info['channel_name']}")
                if handle_info.get('connection_name'):
                    print(f"  - Connection: {handle_info['connection_name']}")
        
        # Extract queue status using our module
        print()
        print("-" * 70)
        print("Step 5: Extracting Queue Status with dis_ql_status Module")
        print("-" * 70)
        
        extractor = QueueStatusExtractor()
        extracted_data = extractor.extract_multiple_queue_status(parsed_messages)
        
        print(f"\n✓ Extracted {len(extracted_data)} queue status records")
        
        for data in extracted_data:
            print(f"\nExtracted Data:")
            print(f"  Queue: {data.get('queue_name', 'N/A')}")
            print(f"  Depth: {data.get('current_q_depth', 'N/A')}")
            print(f"  Input Handles: {data.get('open_input_count', 'N/A')}")
            print(f"  Output Handles: {data.get('open_output_count', 'N/A')}")
            if data.get('last_get_date'):
                print(f"  Last GET: {data.get('last_get_date')} {data.get('last_get_time', '')}")
            if data.get('last_put_date'):
                print(f"  Last PUT: {data.get('last_put_date')} {data.get('last_put_time', '')}")
        
        # Generate Prometheus metrics
        print()
        print("-" * 70)
        print("Step 6: Generating Prometheus Metrics")
        print("-" * 70)
        
        exporter = PrometheusMetricsExporter()
        count = exporter.process_queue_status_data(
            extracted_data,
            queue_manager=MQ_CONFIG['queue_manager']
        )
        
        print(f"\n✓ Processed {count} records into Prometheus metrics")
        
        # Export to Prometheus format
        prometheus_output = exporter.export_prometheus_format()
        
        # Save to file
        output_file = 'queue_status_metrics.txt'
        with open(output_file, 'w') as f:
            f.write(prometheus_output)
        
        print(f"✓ Prometheus metrics saved to: {output_file}")
        
        # Show sample output
        print("\nSample Prometheus Metrics:")
        print("-" * 70)
        lines = prometheus_output.split('\n')
        for line in lines[:30]:  # Show first 30 lines
            if line.strip():
                print(line)
        
        if len(lines) > 30:
            print(f"... ({len(lines) - 30} more lines in {output_file})")
        
        # Export to CSV
        print()
        print("-" * 70)
        print("Step 7: Exporting to CSV")
        print("-" * 70)
        
        csv_file = 'queue_status_data.csv'
        extracted, metrics = extract_and_publish_queue_status(
            parsed_messages,
            queue_manager=MQ_CONFIG['queue_manager'],
            csv_output=csv_file
        )
        
        print(f"\n✓ CSV data saved to: {csv_file}")
        print(f"✓ Total records: {len(extracted)}")
        
        # Final summary
        print()
        print("=" * 70)
        print("TEST SUMMARY")
        print("=" * 70)
        print(f"✓ Connected to: {MQ_CONFIG['queue_manager']}")
        print(f"✓ Local queues found: {len(local_queues)}")
        print(f"✓ Queue status responses: {len(responses)}")
        print(f"✓ Records extracted: {len(extracted_data)}")
        print(f"✓ Prometheus metrics: {output_file}")
        print(f"✓ CSV data: {csv_file}")
        print()
        print("All queue status functionality working correctly with live MQ!")
        print("=" * 70)
        print()
        
        return 0
        
    except Exception as e:
        logger.error(f"Error during test: {e}")
        import traceback
        traceback.print_exc()
        return 1
        
    finally:
        # Disconnect
        try:
            qmgr.disconnect()
            logger.info("Disconnected from queue manager")
        except:
            pass


if __name__ == '__main__':
    sys.exit(main())
