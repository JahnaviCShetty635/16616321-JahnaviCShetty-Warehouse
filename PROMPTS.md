# Prompt Record

This document contains the prompts I used during the development of my Resilient Warehouse Material Flow Engine project with OpenCode AI. I have arranged them in the order in which I used them.

## Prompt 1 – Understanding the project and preparing the design

I have been assigned a project called Resilient Warehouse Material Flow Engine. First, understand the complete requirements and help me plan how to build it.

The application should support receiving stock, picking stock, moving stock between bins, checking inventory, viewing transaction history and sending live inventory updates using SSE.

I plan to use Python, FastAPI, PostgreSQL, SQLAlchemy and Pytest.

Before writing any application code, help me understand the database design, possible concurrency problems, duplicate transaction handling, batch validation, offline transactions and SSE notifications.

Create DESIGN.md and ASSUMPTIONS.md with the proposed design and assumptions. Do not start writing application code until the design is ready and approved.

## Prompt 2 – Implementing the backend application

Now implement the warehouse inventory application using the approved design and assumptions.

Use Python, FastAPI and PostgreSQL. Organize the project into separate modules for database configuration, models, schemas, routes and business logic.

Create the following API endpoints:

- POST /inventory/receive
- POST /inventory/pick
- POST /inventory/move
- GET /inventory/{bin}
- GET /transactions/{bin}
- GET /stream/inventory

Make sure inventory never becomes negative and all inventory changes happen inside database transactions.

Handle simultaneous requests safely, prevent duplicate transactions using transaction_id, and do not allow different products or batches in an occupied bin.

The MOVE operation should update both bins together. Maintain transaction history, store operator information and timestamps, and send SSE notifications after successful commits.

Add proper request validation and meaningful error messages. Keep passwords and API keys in environment variables instead of source code.

## Prompt 3 – Preparing project documentation

Create or update the README.md, DECISIONS.md and PROMPTS.md files.

In DECISIONS.md, explain what is working, what is partly working and what has not been implemented.

Also include the important architecture decisions, the alternatives considered, why a particular approach was selected and when the decision might need to be changed.

Include examples of mistakes made by AI and how they were identified and corrected, based on what actually happened during development.

Keep PROMPTS.md as a chronological record of the prompts used. Do not invent prompts or claim that they were automatically recorded.

Do not write my personal final approach explanation because I want to write that myself.

## Prompt 4 – Testing the application

Now thoroughly test the warehouse inventory application using Pytest.

Create test cases for receiving stock, picking stock, moving stock, insufficient inventory, batch validation and transaction history.

Also test duplicate transaction IDs, including two requests submitted simultaneously.

Test the important concurrency scenario where a bin initially contains 10 units and two operators simultaneously try to pick 8 and 5 units. Exactly one request should succeed, and the inventory must never become negative.

Check that failed MOVE operations do not partially update either bin. Also verify that SSE notifications are generated only after successful database commits.

Use a real PostgreSQL database for concurrency testing wherever possible. Do not depend only on mocked operations or SQLite.

Run the tests, show the actual results, identify failures and fix the problems you discover. Do not report a test as passed unless it has actually been executed successfully.

## Prompt 5 – Reviewing the complete project

Act as a strict technical reviewer and check my complete warehouse inventory application against the original requirements.

Review inventory correctness, concurrent updates, duplicate request handling, batch isolation, atomic MOVE operations, transaction history, offline conflicts, SSE notifications, API validation, database persistence, performance and test coverage.

Also check whether all required documentation is present and correct.

Find any missing features, bugs or incomplete implementations. Fix problems where possible without making unnecessary changes.

Do not hide errors or claim that something works without testing it.

Finally, give me the exact commands needed to install, run and test the application.

## Prompt 6 – Running the application in VS Code

Explain how to open and run the project in Visual Studio Code using simple step-by-step instructions.

Show me how to open the project folder, activate the Python virtual environment, install dependencies, configure PostgreSQL, run the FastAPI application and execute the Pytest test cases.

Explain how to check whether the application is running correctly and how to open the API documentation in a browser.

Use simple language and provide the terminal commands in the correct order.