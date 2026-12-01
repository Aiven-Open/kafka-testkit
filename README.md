<!--
    Copyright 2026 Aiven Oy and project contributors

    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

    SPDX-License-Identifier: Apache-2.0
-->
kafka-testkit
======================

[![Main push checks](https://github.com/Aiven-Open/kafka-testkit/actions/workflows/Merge_check.yml/badge.svg)](https://github.com/Aiven-Open/kafka-testkit/actions/workflows/Merge_check.yml)

A library of utilities to make testing of kafka connect easier.

Overview
========

The project is designed to make executing Kafka connect tests easier.  It also has application for any java project that needs to start a Kafka system for verification.
We produce and maintain [documentation](https://aiven-open.github.io/kafka-testkit/) as part of this project.

Setup
============

This project uses the Maven build system.  We recommend executing `mvn clean install site` initially to compile the code and generate the documentation locally.
Documentation may be opened by pointing a browser to 'target/site/index.html'.

License
============
kafka-testkit is licensed under the Apache license, version 2.0. Full license text is available in the [LICENSE](LICENSE) file.

Please note that the project explicitly does not require a CLA (Contributor License Agreement) from its contributors.

Contact
============
Bug reports and patches are very welcome, please post them as GitHub issues and pull requests at https://github.com/aiven-open/kafka-testkit . 
To report any possible vulnerabilities or other serious issues please see our [security](SECURITY.md) policy.
