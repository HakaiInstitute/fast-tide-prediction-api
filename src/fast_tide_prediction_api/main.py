from fastapi import FastAPI

from .routes import router

app = FastAPI(
    openapi_tags=[
        {
            "name": "stations",
            "description": "Endpoint to retrieve summary information on stations -- Point de terminaison pour obtenir des informations sommaires sur les stations",
        },
        {
            "name": "data",
            "description": "Endpoint to retrieve data from a specific station -- Point de terminaison pour les données d'une station spécifique",
        },
    ]
)

app.include_router(router)
