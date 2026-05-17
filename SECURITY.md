# System Security Posture

This document analyzes the security posture of the multi-tenant SaaS audit log system.

#### Credential Rotation Strategy
In our current design, Kafka service accounts (principals) and credentials are provisioned once during the bootstrapping phase using SCRAM. In a production environment, a credential rotation strategy is necessary to mitigate the risk of aging passwords.
- **Automated Rotation Pipeline**: Use a secrets manager (e.g., HashiCorp Vault, AWS Secrets Manager) to trigger periodic credential rotation.
- **Downtime-free Rotation**: Kafka supports modifying SCRAM credentials dynamically without restarting the broker. The rotation service would:
  1. Generate a new strong password.
  2. Update the credentials in Kafka using `kafka-configs.sh` or the Admin API.
  3. Update the credential stored in the secrets manager.
  4. The HTTP gateway nodes gracefully fetch the new credential from the secrets manager and reinitialize their Kafka producer clients.

#### Credential Leak Impact and Mitigation
- **Impact**: If a tenant's credentials (e.g., `tenant-acme`) are leaked, the compromised party could produce fraudulent audit events to `audit.tenant-acme.events` or consume sensitive historical audit data for that tenant. However, due to Kafka ACLs, they **cannot** access or modify any other tenant's data (e.g., `audit.tenant-globex.events`). They also cannot produce to system domains like `audit.violations`.
- **Mitigation**: 
  - **Immediate Revocation and Re-issuance**: Disable the compromised SCRAM credential immediately. Generate a new set of credentials and explicitly update the tenant's API integration points.
  - **Network Perimeter Security**: Restrict access to Kafka brokers to internal VPC networks or authenticated API gateways only, so external attackers cannot reach Kafka directly even with valid credentials.
  - **Anomaly Detection**: Use Kafka quotas (already in place) to limit the rate of data exfiltration or injection, preventing denial-of-service and slowing down bulk data theft. Monitor broker metrics for unusual access patterns.

#### Gaps for Enterprise Multi-Tenancy
While topic-level isolation with ACLs is a strong foundation, enterprise environments often require additional layers of security and isolation:
- **Encryption at Rest**: Kafka does not encrypt data on disk by default. For compliance (e.g., SOC 2, HIPAA), cluster-level data at rest encryption (via encrypted volumes) or application-level payload encryption (using KMS) is required.
- **Dedicated Brokers/Clusters (Physical Isolation)**: For extremely sensitive tenants, logical isolation (ACLs) might not be sufficient. Enterprise platforms often offer "dedicated tiers" where high-value tenants get their own physically isolated Kafka cluster.
- **Dynamic Quotas and Resource Sizing**: The static 1MB/s quota might not fit all tenants. We need dynamic tenant tiers (Bronze, Silver, Gold) with varying rate limits and limits on partitions/storage.
- **Data Retention Policies per Tenant**: Currently, archival applies globally. Enterprises might demand tenant-specific data retention periods and archival locations (e.g., their own AWS S3 bucket instead of a shared one).
- **Audit the Auditor**: We log events, but we need robust logging on changes to the Kafka ACLs themselves. Authorization checks on admin operations must be verified and alerted on.
