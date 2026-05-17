<header>
    <h1>Multi-Tenant SaaS Audit Log System with Kafka ACLs and Quotas</h1>
    <p>
        Production-grade secure audit logging platform using Apache Kafka,
        ACLs, Client Quotas, Docker, and MinIO.
    </p>
</header>

<section>
    <h2>Overview</h2>

 
        This project demonstrates how to build a secure and scalable
        multi-tenant audit logging infrastructure using Apache Kafka.
    
    The system provides:

    <ul>
        <li>Strict tenant isolation using Kafka ACLs</li>
        <li>Resource management using Kafka Client Quotas</li>
        <li>SASL/SCRAM authentication</li>
        <li>Audit event ingestion via HTTP API</li>
        <li>Unauthorized access tracking</li>
        <li>Archival of logs into MinIO object storage</li>
        <li>Fully containerized deployment using Docker Compose</li>
    </ul>
</section>

<section>
    <h2>Architecture</h2>

<pre>
+----------------------+
|    Client Apps       |
+----------+-----------+
           |
           | HTTP POST /events
           v
+----------------------+
|   API Gateway/App    |
+----------+-----------+
           |
    +------+------+
    |             |
    v             v
audit.{tenant}.events
audit.violations
           |
           v
     Apache Kafka
           |
           v
   Archival Worker
           |
           v
         MinIO
</pre>
</section>

<section>
    <h2>Features</h2>

    <h3>1. Multi-Tenant Isolation</h3>

    <p>
        Each tenant gets:
    </p>

    <ul>
        <li>Dedicated Kafka topic</li>
        <li>Dedicated credentials</li>
        <li>Independent ACL rules</li>
        <li>Separate quotas</li>
    </ul>

<pre>
Tenant: tenant-acme
Topic: audit.tenant-acme.events
User: tenant-acme
</pre>

    <h3>2. Kafka ACL Enforcement</h3>

<pre>
User:tenant-acme
ALLOW WRITE on Topic:audit.tenant-acme.events
ALLOW READ on Topic:audit.tenant-acme.events
</pre>

    <h3>3. Kafka Client Quotas</h3>

    <ul>
        <li>Producer Quota: 1 MB/s</li>
        <li>Consumer Quota: 1 MB/s</li>
    </ul>

    <h3>4. Violation Logging</h3>

    <p>
        Invalid tenant requests are rejected and logged to
        <code>audit.violations</code>.
    </p>

    <h3>5. MinIO Archival</h3>

<pre>
kafka-archive/{topic_name}/partition={partition_number}/{start_offset}.json
</pre>
</section>

<section>
    <h2>Tech Stack</h2>

    <table>
        <tr>
            <th>Component</th>
            <th>Technology</th>
        </tr>

        <tr>
            <td>Messaging Platform</td>
            <td>Apache Kafka</td>
        </tr>

        <tr>
            <td>Coordination Service</td>
            <td>Zookeeper</td>
        </tr>

        <tr>
            <td>Object Storage</td>
            <td>MinIO</td>
        </tr>

        <tr>
            <td>Backend/API</td>
            <td>Node.js / Spring Boot / Go</td>
        </tr>

        <tr>
            <td>Containerization</td>
            <td>Docker</td>
        </tr>

        <tr>
            <td>Orchestration</td>
            <td>Docker Compose</td>
        </tr>
    </table>
</section>

<section>
    <h2>Repository Structure</h2>

<pre>
.
├── docker-compose.yml
├── provision.sh
├── test_acl_violation.sh
├── test_quota_violation.sh
├── SECURITY.md
├── .env.example
├── app/
├── scripts/
├── configs/
└── README.md
</pre>
</section>

<section>
    <h2>Getting Started</h2>

    <h3>Prerequisites</h3>

    <ul>
        <li>Docker</li>
        <li>Docker Compose</li>
    </ul>

<pre>
docker --version
docker-compose --version
</pre>

    <h3>Start the System</h3>

<pre>
docker-compose up --build -d
</pre>

    <h3>Check Running Containers</h3>

<pre>
docker ps
</pre>
</section>

<section>
    <h2>Provision Multi-Tenant Resources</h2>

<pre>
chmod +x provision.sh
./provision.sh
</pre>

    <p>
        This script automatically:
    </p>

    <ul>
        <li>Creates tenant topics</li>
        <li>Creates SCRAM users</li>
        <li>Applies ACLs</li>
        <li>Configures quotas</li>
        <li>Creates audit violation topic</li>
    </ul>
</section>

<section>
    <h2>API Usage</h2>

    <h3>Endpoint</h3>

<pre>
POST /events
</pre>

    <h3>Headers</h3>

<pre>
X-Tenant-ID: tenant-acme
Content-Type: application/json
</pre>

    <h3>Request Body</h3>

<pre>
{
  "actor_id": "user-101",
  "action": "LOGIN_SUCCESS",
  "timestamp": "2026-05-15T10:30:00Z",
  "details": {
    "ip": "192.168.1.1"
  }
}
</pre>

    <h3>cURL Example</h3>

<pre>
curl -X POST http://localhost:8080/events \
-H "X-Tenant-ID: tenant-acme" \
-H "Content-Type: application/json" \
-d '{
  "actor_id":"user-101",
  "action":"LOGIN_SUCCESS",
  "timestamp":"2026-05-15T10:30:00Z",
  "details":{"ip":"192.168.1.1"}
}'
</pre>
</section>

<section>
    <h2>Kafka Topic Verification</h2>

<pre>
docker exec kafka kafka-topics.sh \
--bootstrap-server localhost:9092 \
--list
</pre>

    <h3>Expected Topics</h3>

<pre>
audit.tenant-acme.events
audit.tenant-globex.events
audit.tenant-initech.events
audit.violations
</pre>
</section>

<section>
    <h2>ACL Violation Testing</h2>

<pre>
chmod +x test_acl_violation.sh
./test_acl_violation.sh
</pre>

    <p>Expected Error:</p>

<pre>
TopicAuthorizationException
</pre>
</section>

<section>
    <h2>Quota Violation Testing</h2>

<pre>
chmod +x test_quota_violation.sh
./test_quota_violation.sh
</pre>

    <p>
        Kafka broker logs should show throttling metrics like:
    </p>

<pre>
produce-throttle-time-avg
</pre>
</section>

<section>
    <h2>MinIO Access</h2>

    <p><strong>Console URL:</strong></p>

<pre>
http://localhost:9001
</pre>

    <p><strong>Default Credentials:</strong></p>

<pre>
Username: minioadmin
Password: minioadmin
</pre>

    <p><strong>Bucket:</strong></p>

<pre>
kafka-archive
</pre>
</section>

<section>
    <h2>Kafka Security</h2>

    <h3>Authentication</h3>

<pre>
SASL/SCRAM-SHA-256
</pre>

    <h3>Authorization</h3>

    <ul>
        <li>Topic-level ACLs</li>
        <li>Consumer group isolation</li>
        <li>Least privilege access model</li>
    </ul>
</section>

<section>
    <h2>Health Checks</h2>

<pre>
depends_on:
  condition: service_healthy
</pre>

    <p>
        All services contain Docker health checks.
    </p>
</section>

<section>
    <h2>Environment Variables</h2>

    <p>
        The project includes a <code>.env.example</code> file documenting:
    </p>

    <ul>
        <li>Kafka broker addresses</li>
        <li>MinIO endpoint</li>
        <li>Access keys</li>
        <li>Application ports</li>
        <li>Kafka credentials</li>
    </ul>
</section>
