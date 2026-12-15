My Approach

For this project, I used Python and FastAPI to develop the warehouse inventory backend. I selected FastAPI because it is simple to work with and provide  API documentation. also I used PostgreSQL as the database because the application needs to handle multiple inventory requests at the same time. 
I divided the application into separate modules, such as routes, models, schemas, database configuration and services. This makes it easier to understand, maintain and test.
I implemented the main features such as  Receive, Pick and Move operations . I also considered idempotency to prevent duplicate requests from updating inventory more than once.


I selected PostgreSQL instead of SQLite because PostgreSQL provides better support for concurrent database operations. However, it requires additional database setup.

I used FastAPI because it makes API development easier, but proper request validation and exception handling are still necessary.

I used OpenCode AI during development 
It helped me in
1 Creating the backend modules and API endpoints.
2 Identifying possible errors and suggesting corrections.
3 Preparing  project documentation.

Although AI helped with development, I understood that its suggestions were not always guaranteed to be correct. Some generated code and suggestions needed to be reviewed and tested before using them. I learned that generated test cases do not prove that the application works unless they are actually executed.
I also understood the importance of checking concurrency, duplicate transaction handling and database consistency instead of depending only on the generated implementation.

Through this project, I learned how to develop REST APIs using FastAPI, connect an application to PostgreSQL, and organize backend code into separate modules. I also gained an understanding of database transactions, concurrent requests, idempotency, inventory validation and automated testing.

