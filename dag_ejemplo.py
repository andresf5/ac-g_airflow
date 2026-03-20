"""
DAG de ejemplo para Apache Airflow 2.9
Este DAG demuestra las mejores prácticas y características modernas de Airflow
"""

from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Argumentos por defecto para todas las tareas
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'email': ['tu_email@ejemplo.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    dag_id='ejemplo_etl_pipeline',
    default_args=default_args,
    description='Pipeline ETL de ejemplo con Airflow 2.9',
    schedule='0 9 * * *',  # Ejecutar diariamente a las 9 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ejemplo', 'etl', 'tutorial'],
)
def ejemplo_pipeline():
    """
    DAG de ejemplo que implementa un pipeline ETL básico
    """
    
    # Task usando el decorador @task (TaskFlow API)
    @task()
    def extraer_datos():
        """Simula la extracción de datos de una fuente"""
        import json
        
        datos = {
            'fecha': datetime.now().strftime('%Y-%m-%d'),
            'registros': [
                {'id': 1, 'nombre': 'Producto A', 'ventas': 100},
                {'id': 2, 'nombre': 'Producto B', 'ventas': 250},
                {'id': 3, 'nombre': 'Producto C', 'ventas': 175},
            ]
        }
        
        print(f"Datos extraídos: {len(datos['registros'])} registros")
        return datos
    
    @task()
    def transformar_datos(datos: dict):
        """Transforma los datos extraídos"""
        import pandas as pd
        
        df = pd.DataFrame(datos['registros'])
        
        # Agregar columnas calculadas
        df['categoria'] = df['ventas'].apply(
            lambda x: 'Alto' if x > 200 else 'Medio' if x > 150 else 'Bajo'
        )
        df['ventas_con_iva'] = df['ventas'] * 1.19
        
        print(f"Datos transformados: {len(df)} registros")
        print(df.to_string())
        
        return df.to_dict('records')
    
    @task()
    def cargar_datos(datos_transformados: list):
        """Carga los datos transformados (simulado)"""
        print(f"Cargando {len(datos_transformados)} registros al destino")
        
        for registro in datos_transformados:
            print(f"  - {registro['nombre']}: ${registro['ventas_con_iva']:.2f} ({registro['categoria']})")
        
        return {'status': 'success', 'registros_cargados': len(datos_transformados)}
    
    @task()
    def enviar_notificacion(resultado: dict):
        """Envía una notificación sobre el resultado del pipeline"""
        print(f"✓ Pipeline completado exitosamente")
        print(f"  Registros procesados: {resultado['registros_cargados']}")
        print(f"  Status: {resultado['status']}")
    
    # Task usando BashOperator tradicional
    verificar_inicio = BashOperator(
        task_id='verificar_inicio',
        bash_command='echo "Iniciando pipeline ETL en $(date)"',
    )
    
    limpiar_temporal = BashOperator(
        task_id='limpiar_archivos_temporales',
        bash_command='echo "Limpiando archivos temporales..."',
    )
    
    # Definir el flujo de tareas
    verificar_inicio >> extraer_datos()
    
    datos_extraidos = extraer_datos()
    datos_transformados = transformar_datos(datos_extraidos)
    resultado_carga = cargar_datos(datos_transformados)
    
    resultado_carga >> [enviar_notificacion(resultado_carga), limpiar_temporal]

# Instanciar el DAG
dag_instance = ejemplo_pipeline()