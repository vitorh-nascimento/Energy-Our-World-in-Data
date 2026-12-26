# Upgrade Databricks SDK to the latest version and restart Python to see updated packages
%pip install --upgrade databricks-sdk==0.70.0
%restart_python

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import JobSettings as Job

w = WorkspaceClient()

# Pasta do repositório no workspace de quem executa
repo_path = f"/Workspace/Users/{w.current_user.me().user_name}/Energy-Our-World-in-Data"


ETL_Energy_SilverLayer = Job.from_dict(
    {
        "name": "ETL_Energy_SilverLayer",
        "tasks": [
            {
                "task_key": "Transform_Country",
                "notebook_task": {
                    "notebook_path": f"{repo_path}/Notebooks/2_Silver/2_2_Silver_Tranform_Country",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Transform_Energy",
                "depends_on": [
                    {
                        "task_key": "Transform_Country",
                    },
                ],
                "notebook_task": {
                    "notebook_path": f"{repo_path}/Notebooks/2_Silver/2_3_Silver_Transform_Energy",
                    "source": "WORKSPACE",
                },
            },
        ],
        "queue": {
            "enabled": True,
        },
        "performance_target": "PERFORMANCE_OPTIMIZED",
    }
)

w.jobs.reset(new_settings=ETL_Energy_SilverLayer, job_id=759408319110101)
# or create a new job using: w.jobs.create(**ETL_Energy_SilverLayer.as_shallow_dict())
