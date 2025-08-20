import json
import os
from datetime import datetime, timedelta
from typing import Dict, Any, List

import pandas as pd
import requests
from airflow.utils.trigger_rule import TriggerRule
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from urllib3.exceptions import InsecureRequestWarning

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.exceptions import AirflowException

import sys
sys.path.append('/usr/local/airflow/include')
from canvas import APIClient, endpoints

requests.packages.urllib3.disable_warnings(category=InsecureRequestWarning)

# Load environment variables
load_dotenv()

# Configuration
CONNECTION_INFO = {
    "dataSource": {
        "parameters": {
            "hostName": Variable.get("CANVAS_HOSTNAME", "https://evisions.instructure.com/"),
            "accountId": Variable.get("CANVAS_ACCOUNT_ID", "1")
        }
    },
    "credentials": {
        "bearerToken": {
            "secrets": {
                "bearerToken": {
                    "value": Variable.get("CANVAS_API_TOKEN")
                }
            }
        }
    }
}

# Database configuration
DB_CONFIG = {
    "host": Variable.get("POSTGRES_HOST", "localhost"),
    "port": Variable.get("POSTGRES_PORT", "5432"),
    "database": Variable.get("POSTGRES_DB", "canvas_data"),
    "user": Variable.get("POSTGRES_USER", "postgres"),
    "password": Variable.get("POSTGRES_PASSWORD")
}


def get_db_connection_string():
    """Get PostgreSQL connection string"""
    return f"postgresql://{DB_CONFIG['user']}:{DB_CONFIG['password']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"


def normalize_json_data(data):
    """
    Normalize JSON data to handle nested objects and arrays
    Convert dict/list values to JSON strings
    """
    if isinstance(data, list):
        return [normalize_json_data(item) for item in data]
    elif isinstance(data, dict):
        normalized = {}
        for key, value in data.items():
            if isinstance(value, (dict, list)):
                # Convert nested objects/arrays to JSON strings
                normalized[key] = json.dumps(value, default=str)
            elif pd.isna(value) or value is None:
                normalized[key] = None
            else:
                normalized[key] = value
        return normalized
    else:
        return data


def prepare_dataframe_for_db(df):
    """
    Prepare DataFrame for database insertion by handling complex data types
    """
    # Create a copy to avoid modifying original data
    df_copy = df.copy()

    for column in df_copy.columns:
        # Check if column contains dict or list objects
        if df_copy[column].dtype == 'object':
            # Convert complex objects to JSON strings
            df_copy[column] = df_copy[column].apply(
                lambda x: json.dumps(x, default=str) if isinstance(x, (dict, list)) else x
            )

    return df_copy


def log_json_results(data: Any, endpoint_name: str, sample_count: int = 1) -> None:
    """Log JSON results with specified number of sample records"""
    print(f"=== Processing {endpoint_name} ===")

    if isinstance(data, list) and len(data) > 0:
        print(f"Total records: {len(data)}")

        # Log sample records
        sample_size = min(sample_count, len(data))
        for i in range(sample_size):
            print(f"Sample record {i + 1}:")
            print(json.dumps(data[i], indent=2, default=str))

        if len(data) > sample_count:
            print(f"... and {len(data) - sample_count} more records")
    elif isinstance(data, dict):
        print(f"Result: {json.dumps(data, indent=2, default=str)}")
    else:
        print(f"Data type: {type(data)}, Value: {data}")


def test_database_connection() -> bool:
    """Test database connection before starting data extraction"""
    try:
        engine = create_engine(get_db_connection_string())
        with engine.connect() as conn:
            result = conn.execute(text("SELECT 1"))
            print("Database connection successful")
            return True
    except Exception as e:
        print(f"Database connection failed: {str(e)}")
        raise AirflowException(f"Database connection failed: {str(e)}")


def initialize_api_client(connection_info: Dict[str, Any]) -> APIClient:
    """Initialize Canvas API client connection"""
    hostname = connection_info["dataSource"]["parameters"]["hostName"]
    account_id = connection_info["dataSource"]["parameters"]["accountId"]
    print(f"Initializing Canvas API client for {hostname} (Account: {account_id})")
    api_client = APIClient(connection_info)
    print("Canvas API client initialized successfully")
    return api_client


@dag(
    dag_id='canvas_data_extraction',
    description='Extract data from Canvas API endpoints and save to PostgreSQL database',
    start_date=datetime(2024, 1, 1),
    schedule='@daily',
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'data-engineering',
        'depends_on_past': False,
        'email_on_failure': True,
        'email_on_retry': False,
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
        'execution_timeout': timedelta(hours=2),
    },
    tags=['canvas', 'etl', 'data-extraction'],
)
def canvas_data_extraction():
    """Canvas Data Extraction DAG using TaskFlow API"""

    @task(task_id='check_database_connection')
    def check_database_connection() -> bool:
        """Task to check database connection"""
        return test_database_connection()

    @task(task_id='fetch_users', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_users_data() -> Dict[str, Any]:
        """Fetch all users from Canvas"""
        print("Fetching users data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_users(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} users")

            # Log sample results
            log_json_results(data, "Users")

            return {"endpoint_name": "Users", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch users: {str(e)}")
            raise AirflowException(f"Failed to fetch users: {str(e)}")

    @task(task_id='fetch_quizzes', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_quizzes_data() -> Dict[str, Any]:
        """Fetch all quizzes from Canvas"""
        print("Fetching quizzes data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_quizzes(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} quizzes")

            # Log sample results
            log_json_results(data, "Quizzes")

            return {"endpoint_name": "Quizzes", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch quizzes: {str(e)}")
            raise AirflowException(f"Failed to fetch quizzes: {str(e)}")

    @task(task_id='fetch_quiz_submissions', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_quiz_submissions_data() -> Dict[str, Any]:
        """Fetch all quiz submissions from Canvas"""
        print("Fetching quiz submissions data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_quiz_submissions(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} quiz submissions")

            # Log sample results
            log_json_results(data, "Quiz Submissions")

            return {"endpoint_name": "Quiz Submissions", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch quiz submissions: {str(e)}")
            raise AirflowException(f"Failed to fetch quiz submissions: {str(e)}")

    @task(task_id='fetch_assignments', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_assignments_data() -> Dict[str, Any]:
        """Fetch all assignments from Canvas"""
        print("Fetching assignments data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_assignments(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} assignments")

            # Log sample results
            log_json_results(data, "Assignments")

            return {"endpoint_name": "Assignments", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch assignments: {str(e)}")
            raise AirflowException(f"Failed to fetch assignments: {str(e)}")

    @task(task_id='fetch_assignment_submissions', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_assignment_submissions_data() -> Dict[str, Any]:
        """Fetch all assignment submissions from Canvas"""
        print("Fetching assignment submissions data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_assignment_submissions(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} assignment submissions")

            # Log sample results
            log_json_results(data, "Assignment Submissions")

            return {"endpoint_name": "Assignment Submissions", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch assignment submissions: {str(e)}")
            raise AirflowException(f"Failed to fetch assignment submissions: {str(e)}")

    @task(task_id='fetch_courses', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_courses_data() -> Dict[str, Any]:
        """Fetch all courses from Canvas"""
        print("Fetching courses data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_courses(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} courses")

            # Log sample results
            log_json_results(data, "Courses")

            return {"endpoint_name": "Courses", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch courses: {str(e)}")
            raise AirflowException(f"Failed to fetch courses: {str(e)}")

    @task(task_id='fetch_course_enrollment', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_course_enrollment_data() -> Dict[str, Any]:
        """Fetch all course enrollments from Canvas"""
        print("Fetching course enrollment data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_course_enrollment(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} course enrollments")

            # Log sample results
            log_json_results(data, "Course Enrollment")

            return {"endpoint_name": "Course Enrollment", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch course enrollments: {str(e)}")
            raise AirflowException(f"Failed to fetch course enrollments: {str(e)}")

    @task(task_id='fetch_discussions', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_discussions_data() -> Dict[str, Any]:
        """Fetch all discussion topics from Canvas"""
        print("Fetching discussions data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_discussion_topics(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} discussion topics")

            # Log sample results
            log_json_results(data, "Discussions")

            return {"endpoint_name": "Discussions", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch discussion topics: {str(e)}")
            raise AirflowException(f"Failed to fetch discussion topics: {str(e)}")

    @task(task_id='fetch_discussion_entries', retries=2, retry_delay=timedelta(minutes=2))
    def fetch_discussion_entries_data() -> Dict[str, Any]:
        """Fetch all discussion entries from Canvas"""
        print("Fetching discussion entries data from Canvas API")
        try:
            api_client = initialize_api_client(CONNECTION_INFO)
            data = endpoints.get_discussion_entries(api_client)
            count = len(data) if isinstance(data, list) else 1
            print(f"Successfully fetched {count} discussion entries")

            # Log sample results
            log_json_results(data, "Discussion Entries")

            return {"endpoint_name": "Discussion Entries", "data": data, "record_count": count, "status": "success"}
        except Exception as e:
            print(f"Failed to fetch discussion entries: {str(e)}")
            raise AirflowException(f"Failed to fetch discussion entries: {str(e)}")

    @task(task_id='save_users_to_db', retries=1)
    def save_users_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save users data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_users",
            endpoint_name="Users"
        )

    @task(task_id='save_quizzes_to_db', retries=1)
    def save_quizzes_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save quizzes data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_quizzes",
            endpoint_name="Quizzes"
        )

    @task(task_id='save_quiz_submissions_to_db', retries=1)
    def save_quiz_submissions_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save quiz submissions data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_quiz_submissions",
            endpoint_name="Quiz Submissions"
        )

    @task(task_id='save_assignments_to_db', retries=1)
    def save_assignments_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save assignments data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_assignments",
            endpoint_name="Assignments"
        )

    @task(task_id='save_assignment_submissions_to_db', retries=1)
    def save_assignment_submissions_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save assignment submissions data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_assignment_submissions",
            endpoint_name="Assignment Submissions"
        )

    @task(task_id='save_courses_to_db', retries=1)
    def save_courses_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save courses data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_courses",
            endpoint_name="Courses"
        )

    @task(task_id='save_course_enrollment_to_db', retries=1)
    def save_course_enrollment_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save course enrollment data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_course_enrollment",
            endpoint_name="Course Enrollment"
        )

    @task(task_id='save_discussions_to_db', retries=1)
    def save_discussions_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save discussions data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_discussions",
            endpoint_name="Discussions"
        )

    @task(task_id='save_discussion_entries_to_db', retries=1)
    def save_discussion_entries_to_db(fetch_result: Dict[str, Any]) -> Dict[str, Any]:
        """Save discussion entries data to PostgreSQL database"""
        return save_data_to_database(
            fetch_result=fetch_result,
            table_name="canvas_discussion_entries",
            endpoint_name="Discussion Entries"
        )

    @task(task_id='generate_summary', trigger_rule=TriggerRule.NONE_FAILED)
    def generate_summary(save_results: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Generate summary of all processed data"""
        print("\n" + "=" * 60)
        print("CANVAS DATA EXTRACTION SUMMARY")
        print("=" * 60)

        total_records = 0
        successful_saves = 0

        for save_result in save_results:
            if save_result and save_result["status"] == "saved":
                endpoint = save_result["endpoint_name"]
                records = save_result["record_count"]
                table_name = save_result.get("table_name", "N/A")
                load_mode = save_result.get("load_mode", "N/A")
                status_icon = "✅"
                total_records += records
                successful_saves += 1
            else:
                endpoint = save_result.get("endpoint_name", "Unknown") if save_result else "Unknown"
                records = 0
                table_name = "N/A"
                load_mode = "N/A"
                status_icon = "⚠️"

            print(f"{status_icon} {endpoint}: {records} records → {table_name} ({load_mode})")

        print(f"\nTotal tables updated: {successful_saves}")
        print(f"Total records saved: {total_records}")
        print("=" * 60)

        return {
            "total_tables_updated": successful_saves,
            "total_records_saved": total_records,
            "summary": "Canvas data extraction completed"
        }

    # Helper function for saving data (moved outside @task to avoid serialization issues)
    def save_data_to_database(fetch_result: Dict[str, Any], table_name: str, endpoint_name: str,
                              load_mode: str = None) -> Dict[str, Any]:
        """Generic function to save data to database"""
        if load_mode is None:
            load_mode = Variable.get("CANVAS_LOAD_MODE", "replace")

        print(f"Saving {endpoint_name} data to database table: {table_name} (mode: {load_mode})")

        data = fetch_result["data"]
        record_count = fetch_result["record_count"]

        try:
            engine = create_engine(get_db_connection_string())

            if isinstance(data, list) and len(data) > 0:
                # Normalize data to handle nested objects
                normalized_data = normalize_json_data(data)
                df = pd.DataFrame(normalized_data)

                # Prepare DataFrame for database insertion
                df_prepared = prepare_dataframe_for_db(df)

                # Save to database with specified load mode
                df_prepared.to_sql(table_name, engine, if_exists=load_mode, index=False, method='multi')

                print(f"Successfully saved {len(df_prepared)} {endpoint_name} records to {table_name}")

                return {
                    "endpoint_name": endpoint_name,
                    "table_name": table_name,
                    "record_count": len(df_prepared),
                    "load_mode": load_mode,
                    "status": "saved"
                }
            else:
                print(f"No data to save for {endpoint_name}")
                return {
                    "endpoint_name": endpoint_name,
                    "table_name": table_name,
                    "record_count": 0,
                    "load_mode": load_mode,
                    "status": "no_data"
                }

        except Exception as e:
            print(f"Failed to save {endpoint_name} data to database: {str(e)}")
            raise AirflowException(f"Failed to save {endpoint_name} data to database: {str(e)}")

    # Define task dependencies
    db_check = check_database_connection()

    # Fetch tasks (run in parallel after DB check)
    users_data = fetch_users_data()
    quizzes_data = fetch_quizzes_data()
    quiz_submissions_data = fetch_quiz_submissions_data()
    assignments_data = fetch_assignments_data()
    assignment_submissions_data = fetch_assignment_submissions_data()
    courses_data = fetch_courses_data()
    course_enrollment_data = fetch_course_enrollment_data()
    discussions_data = fetch_discussions_data()
    discussion_entries_data = fetch_discussion_entries_data()

    # Save tasks (depend on corresponding fetch tasks)
    users_saved = save_users_to_db(users_data)
    quizzes_saved = save_quizzes_to_db(quizzes_data)
    quiz_submissions_saved = save_quiz_submissions_to_db(quiz_submissions_data)
    assignments_saved = save_assignments_to_db(assignments_data)
    assignment_submissions_saved = save_assignment_submissions_to_db(assignment_submissions_data)
    courses_saved = save_courses_to_db(courses_data)
    course_enrollment_saved = save_course_enrollment_to_db(course_enrollment_data)
    discussions_saved = save_discussions_to_db(discussions_data)
    discussion_entries_saved = save_discussion_entries_to_db(discussion_entries_data)

    # Summary task (waits for all save tasks)
    summary = generate_summary([
        users_saved,
        quizzes_saved,
        quiz_submissions_saved,
        assignments_saved,
        assignment_submissions_saved,
        courses_saved,
        course_enrollment_saved,
        discussions_saved,
        discussion_entries_saved
    ])

    # Set dependencies
    db_check >> [users_data, quizzes_data, quiz_submissions_data, assignments_data,
                 assignment_submissions_data, courses_data, course_enrollment_data,
                 discussions_data, discussion_entries_data]


# Instantiate the DAG
canvas_dag = canvas_data_extraction()