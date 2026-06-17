### Design and Implementation

In this solution, the overall workflow is designed around a fixed input contract. Users always submit their requests using the same data structure, regardless of the target API. Once a request enters the system, it is routed to the appropriate provider based on the API endpoint being called.

Since each provider expects a different input format, the incoming user data must be transformed into the provider-specific structure. To achieve this, I used the Adapter Design Pattern. An Abstract Base Class defines a common interface that is recognized by the rest of the system, while each adapter is responsible for implementing the provider-specific transformation logic. This approach hides implementation details from other components, reduces coupling, and makes the system easily extensible. Adding support for a new route only requires implementing a new adapter without affecting existing functionality.

For request processing, one possible approach would be to implement a single manager responsible for creating and managing queues for all adapters. However, this would reduce code maintainability and limit system scalability. Instead, I assigned a dedicated worker to each adapter. Each worker is responsible for processing tasks related to its corresponding adapter. While this increases development effort, it significantly improves scalability and reduces dependencies between different parts of the system.

Because all workers currently follow the same processing workflow, I intentionally avoided introducing additional abstractions to prevent over-engineering. However, if future requirements introduce different processing strategies for different workers, the Strategy Pattern could be used to encapsulate and manage those behaviors effectively.

The system also includes a ProviderConfig component. Since configuration management follows the same process for all adapters, a shared implementation is sufficient and avoids unnecessary duplication.

### Priority Handling

Task prioritization is also supported. Internally, priority values are inverted so that higher-priority requests are processed first. Requests with the same priority are ordered using a sequence number, ensuring FIFO (First In, First Out) behavior among tasks with equal priority.

### Execution Modes

The application provides two execution modes:

* `run_demo()`: Executes a predefined set of requests to demonstrate the system behavior.
* `run_cli()`: Allows users to submit requests interactively through the command line and observe how they are processed by the system.


### Assumptions and Trade-offs

* I assumed that all incoming requests follow a consistent input schema regardless of the target provider.
* I prioritized scalability and extensibility over implementation simplicity by assigning a dedicated worker to each adapter.
* To avoid over-engineering, I did not introduce separate worker strategies because all workers currently follow the same workflow. However, if different workers require different processing behaviors in the future, the Strategy Pattern would be a suitable approach to encapsulate these variations while maintaining flexibility, scalability, and easier future expansion.
* The Adapter Pattern introduces additional classes and abstraction layers, increasing initial complexity, but it significantly improves maintainability and makes future provider integrations easier.
* The dedicated-worker architecture consumes more resources than a centralized manager approach, but it provides better isolation, scalability, and easier future expansion.


