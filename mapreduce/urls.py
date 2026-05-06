from django.urls import path
from . import views

app_name = 'mapreduce'

urlpatterns = [
    path('', views.mapreduce_dashboard, name='dashboard'),
    path('run/', views.run_mapreduce, name='run'),
    path('run/job1/', views.run_job1, name='run_job1'),
    path('run/job2/', views.run_job2, name='run_job2'),
    path('run/job3/', views.run_job3, name='run_job3'),
    path('results/job1/', views.result_job1, name='result_job1'),
    path('results/job2/', views.result_job2, name='result_job2'),
    path('results/job3/', views.result_job3, name='result_job3'),
    path('api/stats/', views.api_stats, name='api_stats'),
]
