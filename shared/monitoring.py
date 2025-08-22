from datetime import datetime
from typing import Dict, List, Optional
from pydantic import BaseModel
import json
import threading

class EventLog(BaseModel):
    event_id: str
    event_type: str
    service_name: str
    timestamp: datetime
    correlation_id: str
    status: str  # 'received', 'processing', 'completed', 'failed'
    details: Optional[Dict] = None

class ServiceStatus(BaseModel):
    service_name: str
    status: str  # 'healthy', 'degraded', 'unhealthy'
    last_heartbeat: datetime
    events_processed: int
    events_failed: int

class EventFlowMonitor:
    """
    Singleton class to monitor event flow across all services
    """
    _instance = None
    _lock = threading.Lock()
    
    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance
    
    def __init__(self):
        if self._initialized:
            return
        self.event_logs: List[EventLog] = []
        self.service_statuses: Dict[str, ServiceStatus] = {}
        self._lock = threading.Lock()
        self._initialized = True
    
    def log_event(self, event_type: str, service_name: str, correlation_id: str, 
                  status: str = 'received', event_id: str = None, details: Dict = None):
        """Log an event in the monitoring system"""
        with self._lock:
            event_log = EventLog(
                event_id=event_id or f"{service_name}_{datetime.now().timestamp()}",
                event_type=event_type,
                service_name=service_name,
                timestamp=datetime.now(),
                correlation_id=correlation_id,
                status=status,
                details=details or {}
            )
            self.event_logs.append(event_log)
            
            # Keep only last 1000 events to prevent memory issues
            if len(self.event_logs) > 1000:
                self.event_logs = self.event_logs[-1000:]
    
    def update_service_status(self, service_name: str, status: str = 'healthy', 
                            events_processed: int = 0, events_failed: int = 0):
        """Update service status"""
        with self._lock:
            self.service_statuses[service_name] = ServiceStatus(
                service_name=service_name,
                status=status,
                last_heartbeat=datetime.now(),
                events_processed=events_processed,
                events_failed=events_failed
            )
    
    def get_event_flow(self, correlation_id: str) -> List[EventLog]:
        """Get all events for a specific correlation ID (order)"""
        with self._lock:
            return [event for event in self.event_logs if event.correlation_id == correlation_id]
    
    def get_service_health(self) -> Dict[str, ServiceStatus]:
        """Get health status of all services"""
        with self._lock:
            return self.service_statuses.copy()
    
    def get_recent_events(self, limit: int = 50) -> List[EventLog]:
        """Get recent events across all services"""
        with self._lock:
            return sorted(self.event_logs[-limit:], key=lambda x: x.timestamp, reverse=True)
    
    def get_flow_summary(self) -> Dict:
        """Get a summary of the event flow health"""
        with self._lock:
            total_events = len(self.event_logs)
            failed_events = len([e for e in self.event_logs if e.status == 'failed'])
            
            service_health = {}
            for service_name, status in self.service_statuses.items():
                time_since_heartbeat = (datetime.now() - status.last_heartbeat).total_seconds()
                health = 'healthy' if time_since_heartbeat < 60 else 'stale'
                service_health[service_name] = {
                    'status': health,
                    'events_processed': status.events_processed,
                    'events_failed': status.events_failed,
                    'last_seen': time_since_heartbeat
                }
            
            return {
                'total_events': total_events,
                'failed_events': failed_events,
                'success_rate': ((total_events - failed_events) / total_events * 100) if total_events > 0 else 0,
                'services': service_health,
                'timestamp': datetime.now().isoformat()
            }
    
    def export_logs(self, filename: str = None):
        """Export event logs to JSON file"""
        if filename is None:
            filename = f"event_logs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        
        with self._lock:
            data = {
                'export_timestamp': datetime.now().isoformat(),
                'total_events': len(self.event_logs),
                'events': [event.dict() for event in self.event_logs],
                'services': {name: status.dict() for name, status in self.service_statuses.items()}
            }
        
        with open(filename, 'w') as f:
            json.dump(data, f, indent=2, default=str)
        
        return filename

# Global monitor instance
monitor = EventFlowMonitor()