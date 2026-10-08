## ADDED Requirements

### Requirement: Health endpoint
The service SHALL respond to `GET /health` with HTTP 200 and a JSON
object containing `"status": "ok"` within 2 seconds of container
start.

#### Scenario: Service is running
- WHEN a client sends `GET /health` to port 8080
- THEN the response is HTTP 200 with a JSON body where `status`
  equals `"ok"`

#### Scenario: Unknown path
- WHEN a client sends `GET /unknown`
- THEN the response is HTTP 404

### Requirement: Reproducible container build
The Docker image SHALL be built from a base image pinned by its
sha256 digest, and SHALL build without network access beyond what the
base image provides.

#### Scenario: Building the image
- WHEN `docker build --tag hw1 .` is run
- THEN the build completes successfully without requiring additional
  network requests for dependencies
