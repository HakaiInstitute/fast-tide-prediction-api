from fastapi import Depends, FastAPI

from .routes import router
from .utils import verify_credentials

app = FastAPI(
    title="Fast Tide Prediction API",
    description="High performance modelled tide prediction",
    contact={
        "name": "Hakai Institute",
        "email": "taylor.denouden@hakai.org",
    },
    dependencies=[Depends(verify_credentials)],
    openapi_tags=[
        {
            "name": "stations",
            "description": "Endpoint to retrieve summary information on stations",
        },
        {
            "name": "data",
            "description": "Endpoint to retrieve data from a specific station",
        },
    ],
)

app.include_router(router)
