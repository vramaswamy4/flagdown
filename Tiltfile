# Load the restart_process extension
load('ext://restart_process', 'docker_build_with_restart')

### K8s Config ###

# Uncomment to use secrets
# k8s_yaml('./infra/development/k8s/secrets.yaml')

k8s_yaml('./infra/development/k8s/app-config.yaml')

### Message broker ###

# The services don't wait for RabbitMQ here: each one retries its connection
# with backoff, so they start in any order, as they would in a real cluster.
k8s_yaml('./infra/development/k8s/rabbitmq-deployment.yaml')
k8s_resource('rabbitmq', port_forwards=['5672', '15672'], labels="infrastructure")

### Database ###

k8s_yaml('./infra/development/k8s/mongodb-deployment.yaml')
k8s_resource('mongodb', port_forwards=['27017'], labels="infrastructure")

### Driver-location pipeline ###

k8s_yaml('./infra/development/k8s/kafka-deployment.yaml')
k8s_resource('kafka', port_forwards=['29092'], labels="infrastructure")
k8s_yaml('./infra/development/k8s/redis-deployment.yaml')
k8s_resource('redis', port_forwards=['6379'], labels="infrastructure")

### Observability ###

k8s_yaml('./infra/development/k8s/prometheus-deployment.yaml')
k8s_resource('prometheus', port_forwards=['9090'], labels="observability",
             objects=['prometheus:serviceaccount', 'prometheus:clusterrole', 'prometheus:clusterrolebinding', 'prometheus-config:configmap'])

# The dashboard JSON lives in the repo; this turns the folder into a ConfigMap,
# and Tilt reapplies it when a file in it changes.
k8s_yaml(local('kubectl create configmap grafana-dashboards --from-file=./infra/development/grafana --dry-run=client -o yaml', quiet=True))
watch_file('./infra/development/grafana')
k8s_yaml('./infra/development/k8s/grafana-deployment.yaml')
# Host port 3001: the web app has 3000.
k8s_resource('grafana', port_forwards=['3001:3000'], labels="observability",
             objects=['grafana-provisioning:configmap', 'grafana-dashboards:configmap'])

k8s_yaml('./infra/development/k8s/jaeger-deployment.yaml')
k8s_resource('jaeger', port_forwards=['16686'], labels="observability")

### End of Observability ###

### End of K8s Config ###
### API Gateway ###

# GOARCH is deliberately unset: it defaults to the host arch, so the binary is
# native (arm64 on Apple Silicon) instead of amd64 running under emulation.
# infra/production/ compiles its own binary in a multi-stage build, so this
# only affects local dev.
gateway_compile_cmd = 'CGO_ENABLED=0 GOOS=linux go build -o build/api-gateway ./services/api-gateway'
if os.name == 'nt':
  gateway_compile_cmd = './infra/development/docker/api-gateway-build.bat'

local_resource(
  'api-gateway-compile',
  gateway_compile_cmd,
  deps=['./services/api-gateway', './shared'], labels="compiles")


docker_build_with_restart(
  'flagdown/api-gateway',
  '.',
  entrypoint=['/app/build/api-gateway'],
  dockerfile='./infra/development/docker/api-gateway.Dockerfile',
  only=[
    './build/api-gateway',
    './shared',
  ],
  live_update=[
    sync('./build', '/app/build'),
    sync('./shared', '/app/shared'),
  ],
)

k8s_yaml('./infra/development/k8s/api-gateway-deployment.yaml')
k8s_resource('api-gateway', port_forwards=8081,
             resource_deps=['api-gateway-compile'], labels="services")
### End of API Gateway ###
### Trip Service ###

trip_compile_cmd = 'CGO_ENABLED=0 GOOS=linux go build -o build/trip-service ./services/trip-service/cmd/main.go'
if os.name == 'nt':
 trip_compile_cmd = './infra/development/docker/trip-build.bat'

local_resource(
  'trip-service-compile',
  trip_compile_cmd,
  deps=['./services/trip-service', './shared'], labels="compiles")

docker_build_with_restart(
  'flagdown/trip-service',
  '.',
  entrypoint=['/app/build/trip-service'],
  dockerfile='./infra/development/docker/trip-service.Dockerfile',
  only=[
    './build/trip-service',
    './shared',
  ],
  live_update=[
    sync('./build', '/app/build'),
    sync('./shared', '/app/shared'),
  ],
)

k8s_yaml('./infra/development/k8s/trip-service-deployment.yaml')
k8s_resource('trip-service', resource_deps=['trip-service-compile'], labels="services")

### End of Trip Service ###
### Driver Service ###

driver_compile_cmd = 'CGO_ENABLED=0 GOOS=linux go build -o build/driver-service ./services/driver-service/cmd'
if os.name == 'nt':
 driver_compile_cmd = './infra/development/docker/driver-build.bat'

local_resource(
  'driver-service-compile',
  driver_compile_cmd,
  deps=['./services/driver-service', './shared'], labels="compiles")

docker_build_with_restart(
  'flagdown/driver-service',
  '.',
  entrypoint=['/app/build/driver-service'],
  dockerfile='./infra/development/docker/driver-service.Dockerfile',
  only=[
    './build/driver-service',
    './shared',
  ],
  live_update=[
    sync('./build', '/app/build'),
    sync('./shared', '/app/shared'),
  ],
)

k8s_yaml('./infra/development/k8s/driver-service-deployment.yaml')
k8s_resource('driver-service', resource_deps=['driver-service-compile'], labels="services")

### End of Driver Service ###

### Location Consumer ###

location_compile_cmd = 'CGO_ENABLED=0 GOOS=linux go build -o build/location-consumer ./services/location-consumer/cmd'

local_resource(
  'location-consumer-compile',
  location_compile_cmd,
  deps=['./services/location-consumer', './shared'], labels="compiles")

docker_build_with_restart(
  'flagdown/location-consumer',
  '.',
  entrypoint=['/app/build/location-consumer'],
  dockerfile='./infra/development/docker/location-consumer.Dockerfile',
  only=[
    './build/location-consumer',
    './shared',
  ],
  live_update=[
    sync('./build', '/app/build'),
    sync('./shared', '/app/shared'),
  ],
)

k8s_yaml('./infra/development/k8s/location-consumer-deployment.yaml')
k8s_resource('location-consumer', resource_deps=['location-consumer-compile'], labels="services")

### End of Location Consumer ###
### Web Frontend ###

docker_build(
  'flagdown/web',
  '.',
  dockerfile='./infra/development/docker/web.Dockerfile',
)

k8s_yaml('./infra/development/k8s/web-deployment.yaml')
k8s_resource('web', port_forwards=3000, labels="frontend")

### End of Web Frontend ###