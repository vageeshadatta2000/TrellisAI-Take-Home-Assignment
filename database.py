"""
Database models and connection handling.
"""
from datetime import datetime, timezone
from typing import Dict, Any, Optional
import json

from sqlalchemy import create_engine, Column, String, Float, DateTime, Text, Integer, func
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.dialects.postgresql import JSON
from sqlalchemy.exc import IntegrityError

from dotenv import load_dotenv
import os

load_dotenv()

Base = declarative_base()


class Order(Base):
    __tablename__ = "orders"
    
    id = Column(String, primary_key=True)
    state = Column(String, nullable=False)
    address_json = Column(JSON, nullable=True)
    created_at = Column(DateTime, default=func.now(), nullable=False)
    updated_at = Column(DateTime, default=func.now(), onupdate=func.now(), nullable=False)


class Payment(Base):
    __tablename__ = "payments"
    
    payment_id = Column(String, primary_key=True)
    order_id = Column(String, nullable=False)
    status = Column(String, nullable=False)
    amount = Column(Float, nullable=False)
    created_at = Column(DateTime, default=func.now(), nullable=False)


class Event(Base):
    __tablename__ = "events"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String, nullable=False)
    type = Column(String, nullable=False)
    payload_json = Column(JSON, nullable=True)
    ts = Column(DateTime, default=func.now(), nullable=False)


class Database:
    def __init__(self, database_url: Optional[str] = None):
        self.database_url = database_url or os.getenv("DATABASE_URL", "postgresql://trellis:trellis@localhost:5432/trellis_db")
        self.engine = create_engine(self.database_url)
        self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)
    
    def create_tables(self):
        """Create all tables."""
        Base.metadata.create_all(bind=self.engine)
    
    def get_session(self) -> Session:
        """Get a database session."""
        return self.SessionLocal()
    
    def create_order(self, order_id: str, state: str, address: Dict[str, Any]) -> Order:
        """Create or get an order (idempotent)."""
        session = self.get_session()
        try:
            order = session.query(Order).filter(Order.id == order_id).first()
            if order:
                return order
            
            order = Order(
                id=order_id,
                state=state,
                address_json=address,
            )
            session.add(order)
            session.commit()
            session.refresh(order)
            return order
        except Exception as e:
            session.rollback()
            raise
        finally:
            session.close()
    
    def update_order_state(self, order_id: str, state: str):
        """Update order state."""
        session = self.get_session()
        try:
            order = session.query(Order).filter(Order.id == order_id).first()
            if order:
                order.state = state
                order.updated_at = datetime.now(timezone.utc).replace(tzinfo=None)
                session.commit()
        except Exception as e:
            session.rollback()
            raise
        finally:
            session.close()
    
    def update_order_address(self, order_id: str, address: Dict[str, Any]):
        """Update order shipping address."""
        session = self.get_session()
        try:
            order = session.query(Order).filter(Order.id == order_id).first()
            if order:
                order.address_json = address
                order.updated_at = datetime.now(timezone.utc).replace(tzinfo=None)
                session.commit()
        except Exception as e:
            session.rollback()
            raise
        finally:
            session.close()
    
    def get_order(self, order_id: str) -> Optional[Order]:
        """Get order by ID."""
        session = self.get_session()
        try:
            return session.query(Order).filter(Order.id == order_id).first()
        finally:
            session.close()
    
    def create_payment(self, payment_id: str, order_id: str, status: str, amount: float) -> Payment:
        """Create payment (idempotent)."""
        session = self.get_session()
        try:
            existing = session.query(Payment).filter(Payment.payment_id == payment_id).first()
            if existing:
                return existing
            
            payment = Payment(
                payment_id=payment_id,
                order_id=order_id,
                status=status,
                amount=amount,
            )
            session.add(payment)
            session.commit()
            session.refresh(payment)
            return payment
        except IntegrityError:
            session.rollback()
            return session.query(Payment).filter(Payment.payment_id == payment_id).first()
        except Exception as e:
            session.rollback()
            raise
        finally:
            session.close()
    
    def create_event(self, order_id: str, event_type: str, payload: Dict[str, Any]):
        """Create an event."""
        session = self.get_session()
        try:
            event = Event(
                order_id=order_id,
                type=event_type,
                payload_json=payload,
            )
            session.add(event)
            session.commit()
        except Exception as e:
            session.rollback()
            raise
        finally:
            session.close()

