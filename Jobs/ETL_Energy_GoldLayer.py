# Upgrade Databricks SDK to the latest version and restart Python to see updated packages
%pip install --upgrade databricks-sdk==0.70.0
%restart_python

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import JobSettings as Job

w = WorkspaceClient()

# Pasta do repositório no workspace de quem executa
repo_path = f"/Workspace/Users/{w.current_user.me().user_name}/Energy-Our-World-in-Data"


ETL_Energy_GoldLayer = Job.from_dict(
    {
        "name": "ETL_Energy_GoldLayer",
        "tasks": [
            {
                "task_key": "Merge_DIM_Country",
                "notebook_task": {
                    "notebook_path": f"{repo_path}/Notebooks/3_Gold/3_1_Gold_Dimension_Country",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Merge_FACT_Energy",
                "depends_on": [
                    {
                        "task_key": "Merge_DIM_Country",
                    },
                ],
                "notebook_task": {
                    "notebook_path": f"{repo_path}/Notebooks/3_Gold/3_2_Gold_Fact_Energy",
                    "source": "WORKSPACE",
                },
            },
            {
                "task_key": "Quality_Check",
                "depends_on": [
                    {
                        "task_key": "Merge_FACT_Energy",
                    },
                ],
                "notebook_task": {
                    "notebook_path": f"{repo_path}/Notebooks/3_Gold/3_3_Gold_Quality_Check",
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

w.jobs.reset(new_settings=ETL_Energy_GoldLayer, job_id=392427361447054)
# or create a new job using: w.jobs.create(**ETL_Energy_GoldLayer.as_shallow_dict())
