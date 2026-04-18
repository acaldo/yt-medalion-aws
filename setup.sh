#!/bin/bash
# setup.sh - Infraestructura inicial (S3 Buckets Medallion)

# Cargar variables de entorno
if [ -f .env ]; then
    export $(grep -v '^#' .env | xargs)
fi

echo "🔍 Obteniendo ACCOUNT_ID..."
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

echo "🚀 Verificando/Creando buckets para: $PROJECT_NAME..."

# Definición de los 3 Buckets
BUCKETS=(
    "$PROJECT_NAME-bronze-$ACCOUNT_ID"
    "$PROJECT_NAME-silver-$ACCOUNT_ID"
    "$PROJECT_NAME-gold-$ACCOUNT_ID"
)

for BUCKET in "${BUCKETS[@]}"; do
    # Verificar si el bucket ya existe
    if aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
        echo "✅ El bucket $BUCKET ya existe. Saltando..."
    else
        echo "🆕 Creando bucket: $BUCKET..."
        aws s3api create-bucket \
            --bucket "$BUCKET" \
            --region "$AWS_REGION" \
            $( [ "$AWS_REGION" != "us-east-1" ] && echo "--create-bucket-configuration LocationConstraint=$AWS_REGION" )
    fi
done

echo ""
echo "🎉 Setup verificado correctamente."
echo "   - s3://$PROJECT_NAME-bronze-$ACCOUNT_ID"
echo "   - s3://$PROJECT_NAME-silver-$ACCOUNT_ID"
echo "   - s3://$PROJECT_NAME-gold-$ACCOUNT_ID"
