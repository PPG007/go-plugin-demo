from concurrent import futures
import sys
import time

import grpc
import service_pb2_grpc
import service_pb2
from grpc_health.v1.health import HealthServicer
from grpc_health.v1 import health_pb2, health_pb2_grpc

class GreeterServicer(service_pb2_grpc.GreeterServicer):
    def SayHello(self, request, context):
        return service_pb2.StringResponse(value="Hello from python plugin")

if __name__ == "__main__":
  health = HealthServicer()
  health.set('plugin', health_pb2.HealthCheckResponse.ServingStatus.Value('SERVING'))
  server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
  service_pb2_grpc.add_GreeterServicer_to_server(GreeterServicer(), server)
  health_pb2_grpc.add_HealthServicer_to_server(health, server)
  server.add_insecure_port('127.0.0.1:50051')
  server.start()
  print('1|1|tcp|127.0.0.1:50051|grpc')
  sys.stdout.flush()
  try:
     while True:
        time.sleep(60 * 60 * 24)
  except KeyboardInterrupt:
     server.stop(0)
