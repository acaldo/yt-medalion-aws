#!/bin/bash
# setup.sh - Infraestructura, Carga de Datos y Roles IAM (Idempotente)

# Cargar variables de entorno
if [ -f .env ]; then
    export $(grep -v '^#' .env | xargs)
fi

echo "🚀 Iniciando setup para el proyecto: $PROJECT_NAME..."

# 1. Crear el bucket principal (si no existe)
if aws s3api head-bucket --bucket "$BUCKET_NAME" 2>/dev/null; then
    echo "✅ El bucket $BUCKET_NAME ya existe."
else
    echo "🆕 Creando bucket principal: $BUCKET_NAME..."
    aws s3api create-bucket \
        --bucket "$BUCKET_NAME" --region "$AWS_REGION" \
        $( [ "$AWS_REGION" != "us-east-1" ] && echo "--create-bucket-configuration LocationConstraint=$AWS_REGION" )
fi

# 2. Estructura de carpetas
for PREFIX in "bronze/" "silver/" "gold/"; do
    aws s3api head-object --bucket "$BUCKET_NAME" --key "$PREFIX" 2>/dev/null || \
    aws s3api put-object --bucket "$BUCKET_NAME" --key "$PREFIX" > /dev/null
done

# 3. Configurar Ciclo de Vida (solo si no existe)
if aws s3api get-bucket-lifecycle-configuration --bucket "$BUCKET_NAME" 2>/dev/null | grep -q "BronzeToGlacierDeepArchive"; then
    echo "✅ El ciclo de vida ya está configurado. Saltando..."
else
    echo "⚖️ Configurando Ciclo de Vida para el prefijo bronze/..."
    LIFECYCLE_CONFIG='{
      "Rules": [
        {
          "ID": "BronzeToGlacierDeepArchive",
          "Status": "Enabled",
          "Filter": { "Prefix": "bronze/" },
          "Transitions": [
            { "Days": 30, "StorageClass": "DEEP_ARCHIVE" }
          ]
        }
      ]
    }'
    aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET_NAME" --lifecycle-configuration "$LIFECYCLE_CONFIG"
fi

# 4. Carga de archivos categorizada con limpieza de nombres
echo "📤 Procesando archivos desde data/..."

if [ -d "data" ]; then
    for FILE_PATH in data/*; do
        if [ -f "$FILE_PATH" ]; then
            FILENAME=$(basename "$FILE_PATH")
            CATEGORY=${FILENAME:0:2}
            
            TEMP_NAME=${FILENAME:2}
            NEW_FILENAME=${TEMP_NAME#_}
            
            S3_PATH="bronze/$CATEGORY/$NEW_FILENAME"
            
            if aws s3api head-object --bucket "$BUCKET_NAME" --key "$S3_PATH" 2>/dev/null; then
                echo "   ✅ $NEW_FILENAME ya existe en bronze/$CATEGORY/. Saltando..."
            else
                echo "   ⬆️ Subiendo $FILENAME -> $S3_PATH..."
                aws s3 cp "$FILE_PATH" "s3://$BUCKET_NAME/$S3_PATH"
            fi
        fi
    done
fi

# 5. Configuración EFICIENTE de IAM Role para Lambda
echo "⚖️ Sincronizando IAM Role: $PROJECT_NAME..."

# Definición de Trust Policy
TRUST_POLICY='{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"Service": "lambda.amazonaws.com"},
    "Action": "sts:AssumeRole"
  }]
}'

# Definición de Inline Policy para S3
S3_INLINE_POLICY='{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:PutObject"],
            "Resource": "arn:aws:s3:::'"$BUCKET_NAME"'/*"
        },
        {
            "Effect": "Allow",
            "Action": ["s3:ListBucket"],
            "Resource": "arn:aws:s3:::'"$BUCKET_NAME"'"
        }
    ]
}'

# 5.1 Crear o Actualizar Rol
if aws iam get-role --role-name "$PROJECT_NAME" 2>/dev/null; then
    echo "   ✅ El rol ya existe. Actualizando Trust Policy..."
    aws iam update-assume-role-policy --role-name "$PROJECT_NAME" --policy-document "$TRUST_POLICY"
else
    echo "   🆕 Creando nuevo rol..."
    aws iam create-role --role-name "$PROJECT_NAME" --assume-role-policy-document "$TRUST_POLICY" > /dev/null
fi

# 5.2 Sincronizar Políticas (estas operaciones son seguras de repetir)
aws iam attach-role-policy --role-name "$PROJECT_NAME" --policy-arn "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
aws iam put-role-policy --role-name "$PROJECT_NAME" --policy-name "S3ProjectAccess" --policy-document "$S3_INLINE_POLICY"

echo "✅ IAM Role sincronizado correctamente."
echo "🎉 Proceso finalizado."
