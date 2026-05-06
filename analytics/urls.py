"""
Analytics App — Dataset loader, NoSQL operations, dan dashboard views
"""

from django.urls import path
from . import views

app_name = 'analytics'

urlpatterns = [
    path('', views.home, name='home'),
    path('upload/', views.upload_dataset, name='upload'),
    path('load-kaggle/', views.load_kaggle_dataset, name='load_kaggle'),
    path('products/', views.product_list, name='products'),
    path('products/<str:product_id>/', views.product_detail, name='product_detail'),
    path('api/products/', views.api_products, name='api_products'),
    path('api/summary/', views.api_summary, name='api_summary'),
    path('mongodb-explorer/', views.mongodb_explorer, name='mongodb_explorer'),
]
