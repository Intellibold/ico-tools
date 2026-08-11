# Intellibold Billing Extraction Tools

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![SPDX](https://img.shields.io/badge/SPDX-Apache--2.0-blue.svg)](LICENSE)

Customer-facing tools and scripts used to extract cloud billing and usage data for FinOps, cloud cost optimization, and commercial analysis workflows.

> **License:** Apache License 2.0  
> **SPDX-License-Identifier:** Apache-2.0

## Overview

This repository contains scripts, queries, and supporting utilities that help customers extract billing, usage, pricing, invoice, discount, commitment, reservation, and related cost management data from supported cloud providers.

The tools are intended to be executed by the customer in the customer's own cloud tenant, subscription, account, billing account, project, or equivalent environment. Unless explicitly configured by the customer, these tools do not transmit customer billing data to Intellibold or to any third party.

## Customer data and privacy position

These tools may process commercially sensitive information, including cloud spend, resource usage, billing account metadata, invoice data, pricing data, discounts, commitments, reservation usage, savings plan usage, account identifiers, subscription identifiers, project identifiers, and resource metadata.

Customers are responsible for:

- Reviewing the scripts, queries, and configuration before execution.
- Running the tools only in approved environments.
- Supplying credentials with the minimum permissions required.
- Validating where output files are written.
- Removing or redacting sensitive data before sharing outputs externally.
- Confirming that use complies with internal policies, cloud provider agreements, and applicable laws.

Intellibold does not receive customer billing data unless the customer explicitly chooses to share generated output files or configures the tools to transmit data to an Intellibold-managed destination.

## Security guidance

Before running any script or query in this repository:

1. Review the source code.
2. Confirm the requested cloud permissions.
3. Use least-privilege credentials.
4. Prefer temporary or federated credentials over long-lived secrets.
5. Store output files securely.
6. Do not commit credentials, tokens, billing exports, invoices, or customer data.
7. Do not publish screenshots that reveal customer account identifiers or billing data.

For vulnerability reporting, see [SECURITY.md](SECURITY.md).

## License

This project is licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).

The Apache License 2.0 allows use, modification, distribution, private use, and commercial use, subject to the conditions in the license. It also includes an express patent license from contributors.

## Notices

See [NOTICE](NOTICE) for attribution and project notices.

## Third-party dependencies

Third-party libraries, SDKs, tools, cloud provider samples, and generated artifacts may be subject to their own licenses. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## Contributions

Contributions are welcome under the terms described in [CONTRIBUTING.md](CONTRIBUTING.md). By submitting a contribution, you agree that your contribution is provided under the Apache License 2.0 unless Intellibold has agreed otherwise in writing.

## Disclaimer

These tools are provided as-is, without warranties or service-level commitments. See [DISCLAIMER.md](DISCLAIMER.md).

## Trademark notice

Intellibold names, logos, product names, service names, and related marks are trademarks or trade names of Intellibold or its affiliates. The Apache License 2.0 does not grant trademark rights.
